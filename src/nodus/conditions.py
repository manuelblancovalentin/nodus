"""Launch conditions: boolean expressions over other jobs' states and over time.

Grammar::

    expr  := or
    or    := xor (('||' | 'or') xor)*
    xor   := and (('^' | 'xor') and)*
    and   := not (('&&' | 'and') not)*
    not   := ('!' | 'not') not | atom
    atom  := '(' expr ')' | 'true' | 'false' | FUNC '(' arg ')' | 'delay' '(' expr ',' duration ')'
           | 'check' '(' job ',' name ')' | 'state' '(' job ',' name ')' | 'stalled' '(' job ')'
           | 'plateau' '(' job ',' name ')' | 'metric' '(' job ',' name ')' ('<'|'<='|'>'|'>=') number
           | 'exists' '(' path ')'
    FUNC  := ok | succeeded | failed | done | ended | finished | started | cancelled | after | before
    arg   := job id (12) | task name in a flow (prep, "train[lr=0.1]") | time string ("02:00")
    duration := "90s", "5m", "1h30m", "2 days", "01:30:00", or seconds

Evaluation uses Kleene three-valued logic: every atom is True, False, or None (not decided
yet). A job launches when its condition is True and is ruled out (``dependency_failed``) when
it is False; while it is None the job waits. ``ok(a) || ok(b)`` therefore fires as soon as
either succeeds, and ``ok(a) && ok(b)`` gives up as soon as either fails. ``a ^ b`` (exclusive
or) is decided only once both sides are. Precedence, tightest first: ``!``, ``&&``, ``^``, ``||``.

Atoms over job states:

========= ==================================== ======================================
atom      True when                            False when
========= ==================================== ======================================
ok        the job succeeded                    it ended any other way
failed    it ended without success             it succeeded
done      it ended (any terminal state)        never
started   it was launched                      it ended without ever being launched
cancelled it was cancelled                     it ended any other way
========= ==================================== ======================================

Evidence atoms, for completion that a process's exit does not establish:

- ``check(J, "verified")``: True when job J recorded the named check as passed
  (``nodus progress --check verified --result pass``), False when it recorded it as failed or
  ended without recording it, None until then.
- ``state(J, "ready")``: True once job J's latest attempt has entered the named state
  (``nodus progress --state ready``), even if it has moved on since; False if it ended without
  entering it; None until then. "Has entered", not "is in": nothing runs between ticks, so a
  state that lasted a moment is not missed, and a released job is never held again.
- ``stalled(J)``: True once job J's latest attempt has been silent (no progress line of any kind)
  for longer than its ``stall_after`` while running, read from the file's times, so a stall that
  is already over still counts; False if it ended without one; None until then. J must declare
  ``--stall-after``. Stalled never changes J's outcome or stops it.
- ``plateau(J, "loss")``: True once J's metric has reached a plateau by its spec's rule
  (``--metric-spec loss:min,plateau=0.1%/20``); False if J ended without one.
- ``metric(J, "loss") < 0.05`` (also ``<=``, ``>``, ``>=``): True once some value J reported for
  that metric satisfied the comparison ("has been below", not "is below now"); False if J ended
  without that.
- ``exists("/abs/path/VERIFIED")``: True while a regular file exists at that absolute path, None
  otherwise (never False). Nothing reads the file: publish it atomically (write elsewhere, then
  rename). While a job waits on one, the scheduler looks again every minute.

Time atoms: ``after(T)`` is None before T and True from T on; ``before(T)`` is True before T and
False from T on. T is an absolute time ("2026-12-11 02:00", "2026-12-11T02:00") or a time of
day ("02:00", the next occurrence after submission), resolved to epoch seconds at submit time.

Relative delays: ``delay(E, D)`` is True once E has been True for D without interruption, None
while it counts (or while E is None), and False when E is False. Each delay keeps its own clock,
so delays combine like any other term: under ``&&`` the last one to elapse decides, under ``||``
the first. Clocks are kept per job by the caller (``Clock``): the scheduler records when E became
True in the job's events, so a restart does not restart the countdown. If E stops being True
before D has passed (only possible for terms that can turn back, such as ``before``), the clock
starts again the next time E is True. Nested delays add up.
"""

from __future__ import annotations

import re
import time
from dataclasses import dataclass
from datetime import datetime, timedelta

from . import states as S

JOB_FUNCS = {"ok": "ok", "succeeded": "ok", "failed": "failed", "done": "done", "ended": "done",
             "finished": "done", "started": "started", "cancelled": "cancelled", "canceled": "cancelled"}
EXISTS_EVERY = 60.0  # seconds between looks for a file a waiting job's exists() names
PROGRESS_EVERY = 15.0  # seconds between looks at the progress a waiting job's check() or state() reads
TIME_FUNCS = {"after", "before"}


class ConditionError(ValueError):
    pass


# --------------------------------------------------------------------------- AST


@dataclass(frozen=True)
class Const:
    value: bool


@dataclass(frozen=True)
class JobAtom:
    func: str  # ok | failed | done | started
    ref: str  # job id as text, or a task name before resolution


@dataclass(frozen=True)
class TimeAtom:
    func: str  # after | before
    when: float  # epoch seconds


@dataclass(frozen=True)
class CheckAtom:
    """A term over what a job reported: check(J, NAME), state(J, NAME) or stalled(J) (name "")."""
    ref: str  # job id as text, or a name before resolution
    name: str
    func: str = "check"  # check | state | stalled | plateau | metric
    op: str = ""  # metric: < <= > >=
    value: float = 0.0  # metric: the number compared with


@dataclass(frozen=True)
class FileAtom:
    path: str  # absolute
    func: str = "exists"


@dataclass(frozen=True)
class Delay:
    arg: object
    seconds: float


@dataclass(frozen=True)
class Not:
    arg: object


@dataclass(frozen=True)
class And:
    args: tuple


@dataclass(frozen=True)
class Or:
    args: tuple


@dataclass(frozen=True)
class Xor:
    args: tuple


# --------------------------------------------------------------------------- parsing

_TOKEN = re.compile(
    r"\s*(?:(?P<op>&&|\|\||\^|<=|>=|<|>|!|\(|\))|(?P<str>\"[^\"]*\"|'[^']*')|(?P<word>[A-Za-z0-9_.:\-\[\]=*/+@,]+))"
)


def _tokens(text: str) -> list[str]:
    out, pos = [], 0
    text = text.strip()
    while pos < len(text):
        m = _TOKEN.match(text, pos)
        if not m or m.end() == pos:
            raise ConditionError(f"unexpected character at {pos}: {text[pos:pos + 10]!r}")
        tok = m.group("op") or m.group("str") or m.group("word")
        out.append(tok)
        pos = m.end()
        while pos < len(text) and text[pos].isspace():
            pos += 1
    return out


class _Parser:
    def __init__(self, text: str, now: float):
        self.toks = _tokens(text)
        self.i = 0
        self.now = now
        self.text = text

    def peek(self):
        return self.toks[self.i] if self.i < len(self.toks) else None

    def take(self, expected: str | None = None):
        tok = self.peek()
        if tok is None or (expected is not None and tok != expected):
            raise ConditionError(f"expected {expected or 'more input'!r} in condition {self.text!r}")
        self.i += 1
        return tok

    def parse(self):
        if not self.toks:
            raise ConditionError("empty condition")
        node = self.or_()
        if self.peek() is not None:
            raise ConditionError(f"unexpected {self.peek()!r} in condition {self.text!r}")
        return node

    def or_(self):
        args = [self.xor_()]
        while self.peek() in ("||", "or"):
            self.take()
            args.append(self.xor_())
        return args[0] if len(args) == 1 else Or(tuple(args))

    def xor_(self):
        args = [self.and_()]
        while self.peek() in ("^", "xor"):
            self.take()
            args.append(self.and_())
        return args[0] if len(args) == 1 else Xor(tuple(args))

    def and_(self):
        args = [self.not_()]
        while self.peek() in ("&&", "and"):
            self.take()
            args.append(self.not_())
        return args[0] if len(args) == 1 else And(tuple(args))

    def not_(self):
        if self.peek() in ("!", "not"):
            self.take()
            return Not(self.not_())
        return self.atom()

    def atom(self):
        tok = self.take()
        if tok == "(":
            node = self.or_()
            self.take(")")
            return node
        low = tok.lower()
        if low == "delay":
            return self.delay_()
        if low in ("check", "state", "plateau", "metric"):
            node = self.check_(low)
            return self.compare_(node) if low == "metric" else node
        if low == "stalled":
            return self.stalled_()
        if low == "exists":
            return self.exists_()
        if low in ("true", "false"):
            return Const(low == "true")
        if low in JOB_FUNCS or low in TIME_FUNCS:
            self.take("(")
            arg = self.take()
            if arg in ("(", ")", "&&", "||", "^", "!"):
                raise ConditionError(f"{tok}() needs an argument")
            self.take(")")
            arg = arg[1:-1] if arg[:1] in "\"'" else arg
            if low in TIME_FUNCS:
                return TimeAtom(low, parse_time(arg, self.now))
            return JobAtom(JOB_FUNCS[low], arg)
        raise ConditionError(
            f"unknown term {tok!r} in condition {self.text!r}; use ok(), failed(), done(), started(), cancelled(), "
            "after(), before(), delay(), check(), state(), stalled(), plateau(), metric(), exists(), &&, ||, ^, ! "
            "and parentheses"
        )


    def _unquote(self, tok: str) -> str:
        return tok[1:-1] if tok[:1] in "\"'" and tok[-1:] == tok[:1] and len(tok) > 1 else tok

    def check_(self, func: str = "check"):
        ex = {"check": 'check(12, "verified")', "state": 'state(server, "ready")',
              "plateau": 'plateau(train, "loss")', "metric": 'metric(train, "loss") < 0.05'}[func]
        what = {"check": "a check name", "state": "a state name", "plateau": "a metric name",
                "metric": "a metric name"}[func]
        self.take("(")
        ref = self.take()
        if ref in ("(", ")", "&&", "||", "^", "!", ","):
            raise ConditionError(f"{func}() takes a job and {what}, as in {ex}: {self.text!r}")
        name = None
        if "," in ref and ref[:1] not in "\"'":
            ref, _, rest = ref.partition(",")
            name = rest.strip() or self.take()
        if name is None:
            sep = self.take()
            if not sep.startswith(","):
                raise ConditionError(f"{func}() takes a job and {what}, as in {ex}: {self.text!r}")
            name = sep[1:].strip() or self.take()
        self.take(")")
        ref, name = self._unquote(ref), self._unquote(name).strip()
        if not name or name in (")", "("):
            raise ConditionError(f"{func}() needs {what}, as in {ex}: {self.text!r}")
        return CheckAtom(ref, name, func)

    def compare_(self, node):
        op = self.peek()
        if op not in ("<", "<=", ">", ">="):
            raise ConditionError(f'metric() is compared with a number, as in metric(train, "loss") < 0.05: {self.text!r}')
        self.take()
        num = self.take()
        try:
            value = float(num)
        except ValueError:
            raise ConditionError(f"metric() is compared with a number, not {num!r}: {self.text!r}") from None
        if value != value or value in (float("inf"), float("-inf")):
            raise ConditionError(f"metric() is compared with a finite number, not {num!r}")
        return CheckAtom(node.ref, node.name, "metric", op, value)

    def stalled_(self):
        self.take("(")
        ref = self.take()
        if ref in ("(", ")", "&&", "||", "^", "!") or ref.startswith(","):
            raise ConditionError(f"stalled() takes a job, as in stalled(worker): {self.text!r}")
        self.take(")")
        return CheckAtom(self._unquote(ref), "", "stalled")

    def exists_(self):
        import os

        self.take("(")
        path = self.take()
        self.take(")")
        path = os.path.expanduser(self._unquote(path))
        if not os.path.isabs(path):
            raise ConditionError(f"exists() needs an absolute path (or ~/...), not {path!r}")
        return FileAtom(os.path.normpath(path))

    def delay_(self):
        self.take("(")
        inner = self.or_()
        sep = self.take()
        if not sep.startswith(","):
            raise ConditionError(f"delay() takes a condition and a duration, as in delay(ok(12), \"5m\"): {self.text!r}")
        dur = sep[1:].strip() or self.take()
        if dur in ("(", ")", "&&", "||", "^", "!"):
            raise ConditionError(f"delay() needs a duration after the comma, as in delay(ok(12), \"5m\"): {self.text!r}")
        self.take(")")
        dur = dur[1:-1] if dur[:1] in "\"'" else dur
        from .util import parse_duration

        try:
            seconds = parse_duration(dur)
        except ValueError as e:
            raise ConditionError(f"delay(): {e}") from None
        if seconds < 0:
            raise ConditionError("delay(): the duration cannot be negative")
        return Delay(inner, seconds)


def parse(text: str, now: float | None = None):
    return _Parser(text, time.time() if now is None else now).parse()


def parse_time(text: str, now: float) -> float:
    t = text.strip()
    if re.fullmatch(r"@-?\d+(\.\d+)?", t):
        return float(t[1:])  # normalised form: @epoch-seconds
    if re.fullmatch(r"\d+(\.\d+)?", t) and float(t) > 1e9:
        return float(t)  # epoch seconds (normalised form of 0.2.0a0)
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%dT%H:%M", "%Y-%m-%d"):
        try:
            return datetime.strptime(t, fmt).timestamp()
        except ValueError:
            pass
    for fmt in ("%H:%M:%S", "%H:%M"):
        try:
            tod = datetime.strptime(t, fmt).time()
        except ValueError:
            continue
        base = datetime.fromtimestamp(now)
        cand = datetime.combine(base.date(), tod)
        if cand.timestamp() <= now:
            cand += timedelta(days=1)
        return cand.timestamp()
    raise ConditionError(f"cannot parse time {text!r} (use 'HH:MM', 'YYYY-MM-DD HH:MM' or ISO 8601)")


# --------------------------------------------------------------------------- transforms


def resolve(node, resolver):
    """Replace JobAtom refs using *resolver(ref) -> list[int]* (a name may expand to many jobs,
    meaning all of them). Raises ConditionError for unknown refs."""
    if isinstance(node, JobAtom):
        ids = resolver(node.ref)
        if not ids:
            raise ConditionError(f"unknown job {node.ref!r} in condition")
        atoms = tuple(JobAtom(node.func, str(i)) for i in ids)
        return atoms[0] if len(atoms) == 1 else And(atoms)
    if isinstance(node, CheckAtom):
        ids = resolver(node.ref)
        if not ids:
            raise ConditionError(f"unknown job {node.ref!r} in condition")
        atoms = tuple(CheckAtom(str(i), node.name, node.func, node.op, node.value) for i in ids)
        return atoms[0] if len(atoms) == 1 else And(atoms)
    if isinstance(node, Not):
        return Not(resolve(node.arg, resolver))
    if isinstance(node, Delay):
        return Delay(resolve(node.arg, resolver), node.seconds)
    if isinstance(node, (And, Or, Xor)):
        return type(node)(tuple(resolve(a, resolver) for a in node.args))
    return node


def job_atoms(node) -> list:
    """Every term naming a job (JobAtom, CheckAtom): each has .func and .ref."""
    if isinstance(node, (JobAtom, CheckAtom)):
        return [node]
    if isinstance(node, (Not, Delay)):
        return job_atoms(node.arg)
    if isinstance(node, (And, Or, Xor)):
        return [a for x in node.args for a in job_atoms(x)]
    return []


def time_atoms(node) -> list[TimeAtom]:
    if isinstance(node, TimeAtom):
        return [node]
    if isinstance(node, (Not, Delay)):
        return time_atoms(node.arg)
    if isinstance(node, (And, Or, Xor)):
        return [a for x in node.args for a in time_atoms(x)]
    return []


def progress_atoms(node) -> list[CheckAtom]:
    """Terms reading what jobs reported: check(), state(), stalled(), plateau(), metric()."""
    return [a for a in job_atoms(node) if isinstance(a, CheckAtom)]


def file_atoms(node) -> list[FileAtom]:
    if isinstance(node, FileAtom):
        return [node]
    if isinstance(node, (Not, Delay)):
        return file_atoms(node.arg)
    if isinstance(node, (And, Or, Xor)):
        return [a for x in node.args for a in file_atoms(x)]
    return []


def delays(node) -> list[Delay]:
    """Every delay() in the condition, outermost first."""
    if isinstance(node, Delay):
        return [node] + delays(node.arg)
    if isinstance(node, Not):
        return delays(node.arg)
    if isinstance(node, (And, Or, Xor)):
        return [d for x in node.args for d in delays(x)]
    return []


def fmt_seconds(s: float) -> str:
    """60 -> '1m', 5400 -> '1h30m', 90061 -> '1d1h1m1s'."""
    s = int(round(s))
    if s == 0:
        return "0s"
    out = ""
    for unit, n in (("d", 86400), ("h", 3600), ("m", 60), ("s", 1)):
        if s >= n:
            out += f"{s // n}{unit}"
            s %= n
    return out


def _quote(s: str) -> str:
    if '"' not in s:
        return f'"{s}"'
    if "'" not in s:
        return f"'{s}'"
    raise ConditionError(f"a name or path cannot contain both kinds of quote: {s!r}")


_SEP = {And: " && ", Or: " || ", Xor: " ^ "}


def unparse(node, top: bool = True) -> str:
    if isinstance(node, Const):
        return "true" if node.value else "false"
    if isinstance(node, JobAtom):
        return f"{node.func}({node.ref})"
    if isinstance(node, TimeAtom):
        return f"{node.func}(@{node.when:.0f})"
    if isinstance(node, CheckAtom):
        if node.func == "stalled":
            return f"stalled({node.ref})"
        if node.func == "metric":
            return f"metric({node.ref}, {_quote(node.name)}) {node.op} {node.value:g}"
        return f"{node.func}({node.ref}, {_quote(node.name)})"
    if isinstance(node, FileAtom):
        return f"exists({_quote(node.path)})"
    if isinstance(node, Not):
        return "!" + unparse(node.arg, False)
    if isinstance(node, Delay):
        return f"delay({unparse(node.arg)}, {fmt_seconds(node.seconds)})"
    s = _SEP[type(node)].join(unparse(a, False) for a in node.args)
    return s if top else f"({s})"


def pretty(node, top: bool = True, label=None, paths: bool = True) -> str:
    """Human form: like unparse, but with readable times and, given *label(id)*, job names.
    With *paths* False, exists() paths are hidden (progress-only and blinded views)."""
    if isinstance(node, JobAtom) and label is not None and node.ref.isdigit():
        return f"{node.func}({label(int(node.ref))})"
    if isinstance(node, CheckAtom):
        who = label(int(node.ref)) if label is not None and node.ref.isdigit() else node.ref
        if node.func == "stalled":
            return f"stalled({who})"
        if node.func == "metric":
            return f"metric({who}, {_quote(node.name)}) {node.op} {node.value:g}"
        return f"{node.func}({who}, {_quote(node.name)})"
    if isinstance(node, FileAtom):
        return unparse(node) if paths else 'exists("…")'
    if isinstance(node, TimeAtom):
        return f'{node.func}("{datetime.fromtimestamp(node.when):%Y-%m-%d %H:%M}")'
    if isinstance(node, Not):
        return "!" + pretty(node.arg, False, label, paths)
    if isinstance(node, Delay):
        return f'delay({pretty(node.arg, True, label, paths)}, "{fmt_seconds(node.seconds)}")'
    if isinstance(node, (And, Or, Xor)):
        s = _SEP[type(node)].join(pretty(a, False, label, paths) for a in node.args)
        return s if top else f"({s})"
    return unparse(node, top)


# --------------------------------------------------------------------------- evaluation


def atom_value(func: str, state: str, launched: bool) -> bool | None:
    terminal = state in S.TERMINAL
    if func == "started":
        if launched:
            return True
        return False if terminal else None
    if not terminal:
        return None
    if func == "done":
        return True
    if func == "cancelled":
        return state == S.CANCELLED
    ok = state == S.SUCCEEDED
    return ok if func == "ok" else not ok


class Clock:
    """When each delay's condition became True, for one job's current wait.

    *since* maps a delay's key (``unparse`` of the delay) to epoch seconds. With *record*,
    evaluation adds clocks that start and removes ones that stop, and lists those changes in
    *changes* (``("started"|"reset", key, at, deadline)``) for the caller to persist. Without it
    (display), a delay whose clock has not been recorded counts from *now*."""

    def __init__(self, since: dict | None = None, record: bool = False):
        self.since = dict(since or {})
        self.record = record
        self.changes: list[tuple] = []
        self.elapsed: dict[str, float] = {}  # key -> seconds late, for delays found elapsed

    @classmethod
    def from_events(cls, events: list[dict], record: bool = False) -> "Clock":
        """Clocks of the current wait: delay events after the latest rerun request or launch."""
        since: dict = {}
        for e in events:
            t = e.get("type")
            if t in ("rerun_requested", "launched"):
                since = {}
            elif t == "delay_started":
                since[e["key"]] = float(e["at"])
            elif t == "delay_reset":
                since.pop(e["key"], None)
        return cls(since, record)


def delay_key(node: Delay) -> str:
    return unparse(node)


def check_value(lookup, jid: int, name: str) -> bool | None:
    """*lookup.check(jid, name)* -> 'passed' | 'failed' | 'skipped' | None. A job that ended without
    recording the check never will: False."""
    res = getattr(lookup, "check", lambda j, n: None)(jid, name)
    if res == "passed":
        return True
    if res is not None:
        return False
    state, _ = lookup(jid)
    return False if state in S.TERMINAL else None


def progress_value(lookup, jid: int, atom) -> bool | None:
    """state() / stalled() / plateau() / metric(): *lookup.progress(jid, atom)* -> True once it has
    happened (in the latest attempt), else None. A job that ended without it never will: False."""
    if getattr(lookup, "progress", lambda j, a: None)(jid, atom):
        return True
    state, _ = lookup(jid)
    return False if state in S.TERMINAL else None


def file_value(lookup, path: str) -> bool | None:
    """*lookup.exists(path)* -> bool. Absence is not evidence of anything: None, never False."""
    probe = getattr(lookup, "exists", None)
    if probe is None:
        import os

        probe = os.path.isfile
    try:
        return True if probe(path) else None
    except OSError:
        return None


def evaluate(node, lookup, now: float | None = None, clock: Clock | None = None):
    """Kleene evaluation. *lookup(job_id:int) -> (state, launched: bool)*. *clock* holds the
    delays' clocks; without one, every delay counts from *now*."""
    now = time.time() if now is None else now
    if isinstance(node, Const):
        return node.value
    if isinstance(node, JobAtom):
        state, launched = lookup(int(node.ref))
        return atom_value(node.func, state, launched)
    if isinstance(node, CheckAtom):
        if node.func != "check":
            return progress_value(lookup, int(node.ref), node)
        return check_value(lookup, int(node.ref), node.name)
    if isinstance(node, FileAtom):
        return file_value(lookup, node.path)
    if isinstance(node, TimeAtom):
        if node.func == "after":
            return True if now >= node.when else None
        return now < node.when
    if isinstance(node, Not):
        v = evaluate(node.arg, lookup, now, clock)
        return None if v is None else not v
    if isinstance(node, Delay):
        v = evaluate(node.arg, lookup, now, clock)
        key = delay_key(node)
        if v is not True:
            if clock is not None and clock.record and key in clock.since:
                del clock.since[key]
                clock.changes.append(("reset", key, now, None))
            return v
        since = clock.since.get(key) if clock is not None else None
        if since is None:
            since = now
            if clock is not None and clock.record:
                clock.since[key] = now
                clock.changes.append(("started", key, now, now + node.seconds))
        if now - since >= node.seconds:
            if clock is not None:
                clock.elapsed[key] = now - since - node.seconds
            return True
        return None
    vals = [evaluate(a, lookup, now, clock) for a in node.args]
    if isinstance(node, Xor):
        if any(v is None for v in vals):
            return None
        return sum(vals) % 2 == 1
    if isinstance(node, And):
        if any(v is False for v in vals):
            return False
        return True if all(v is True for v in vals) else None
    if any(v is True for v in vals):
        return True
    return False if all(v is False for v in vals) else None


def blames_failure(node, lookup) -> bool:
    """True if the condition is false because a job it needed to succeed did not:
    some ok(x) atom that is False in a position where it counts positively."""

    def go(n, positive):
        if isinstance(n, CheckAtom):  # state() and stalled() not happening is no failure: skipped
            return n.func == "check" and positive and check_value(lookup, int(n.ref), n.name) is False
        if isinstance(n, JobAtom):
            if n.func != "ok" or not positive:
                return False
            return atom_value("ok", *lookup(int(n.ref))) is False
        if isinstance(n, Not):
            return go(n.arg, not positive)
        if isinstance(n, Delay):
            return go(n.arg, positive)
        if isinstance(n, (And, Or, Xor)):
            return any(go(a, positive) for a in n.args)
        return False

    return go(node, True)


def explain(node, lookup, now: float | None = None, label=None, clock: Clock | None = None,
            paths: bool = True) -> str:
    """Condition annotated with each atom's current value, for `nodus show`/`tree`. A delay that is
    counting shows the time left; one that has not started shows its length."""
    mark = {True: "✓", False: "✗", None: "…"}
    now = time.time() if now is None else now
    view = Clock(clock.since if clock is not None else {})  # never records

    def go(n, top):
        if isinstance(n, (JobAtom, TimeAtom, Const, CheckAtom, FileAtom)):
            return f"{pretty(n, label=label, paths=paths)}{mark[evaluate(n, lookup, now)]}"
        if isinstance(n, Not):
            return "!" + go(n.arg, False)
        if isinstance(n, Delay):
            v = evaluate(n, lookup, now, view)
            since = view.since.get(delay_key(n))
            if v is None and since is not None:
                state = f"{fmt_seconds(max(0.0, since + n.seconds - now))} left"
            elif v is None:
                state = "not started"
            else:
                state = mark[v]
            return f'delay({go(n.arg, True)}, "{fmt_seconds(n.seconds)}") {state}'.rstrip()
        s = _SEP[type(n)].join(go(a, False) for a in n.args)
        return s if top else f"({s})"

    return go(node, True)
