"""The Python API: context managers, Job handles and composable conditions.

::

    import nodus
    from nodus import JobManager, Project, Scope

    with JobManager() as jm:                         # a store + defaults for everything inside
        with Project("vision", tags=["v3"]):          # project + defaults (tags, cwd, time_limit, ...)
            with Scope("sweep", time_limit="2h"):    # a namespace inside the project (nests)
                a = nodus.submit(["python", "prep.py"], name="prep")
                b = nodus.submit("python check.py", name="check")
                c = nodus.submit("python train.py", when=a & nodus.NOT(b))   # ok(a) && !ok(b)
                d = nodus.submit("python report.py", when=c.done | b.failed)
                d.wait()

Conditions use ``&`` (and), ``|`` (or), ``^`` (xor) and ``~`` (not), or the helpers ``AND``,
``OR``, ``XOR`` and ``NOT``; Python does not allow overloading ``and``/``or``/``not``, so using a
job or a condition in a boolean context raises a ``TypeError`` instead of silently doing the
wrong thing. A :class:`Job` used in a condition means ``ok(job)``; ``job.ok``, ``job.failed``,
``job.done`` and ``job.started`` give the other atoms. ``nodus.after("02:00")`` and
``nodus.before(...)`` are time conditions. Strings are accepted too:
``when="ok(prep) && failed(@other/job)"``.

A :class:`Job` is an ``int`` (its id), so it works anywhere an id does.
"""

from __future__ import annotations

import json

import contextvars
import os
import time
from datetime import datetime

from . import conditions as C
from . import states as S

_DEFAULT_KEYS = ("cwd", "tags", "time_limit", "grace", "tier", "allow_daemons", "env", "shell", "priority", "slots",
                 "needs", "within_window", "cpu_limit", "memory_max", "cpus", "pin_cpus", "stall_after", "primary",
                 "metric_spec")
_stack: contextvars.ContextVar[tuple] = contextvars.ContextVar("nodus_context", default=())
_default_store = None


class _Frame:
    def __init__(self, kind, store=None, project=None, scope=None, defaults=None):
        self.kind, self.store, self.project, self.scope = kind, store, project, scope
        self.defaults = defaults or {}


class _Context:
    """Base for JobManager / Project / Scope: entering pushes a frame of settings."""

    _frame: _Frame

    def __enter__(self):
        self._tokens = getattr(self, "_tokens", [])
        self._tokens.append(_stack.set(_stack.get() + (self._frame,)))
        return self

    def __exit__(self, *exc):
        _stack.reset(self._tokens.pop())
        return False


def _merge_defaults(base: dict, extra: dict) -> dict:
    out = dict(base)
    for k, v in extra.items():
        if v is None:
            continue
        if k == "tags":
            out["tags"] = list(dict.fromkeys(list(out.get("tags", [])) + list(v)))
        elif k == "env":
            out["env"] = {**out.get("env", {}), **v}
        else:
            out[k] = v
    return out


def _check_defaults(d: dict) -> dict:
    bad = set(d) - set(_DEFAULT_KEYS)
    if bad:
        raise TypeError(f"unknown default(s) {sorted(bad)}; allowed: {', '.join(_DEFAULT_KEYS)}")
    return d


class Settings:
    """The effective settings at this point of the context stack."""

    def __init__(self):
        global _default_store
        store, project, scope, defaults = None, None, "", {}
        for f in _stack.get():
            if f.store is not None:
                store = f.store
            if f.kind == "project":
                project, scope = f.project, ""
            elif f.kind == "scope":
                scope = f"{scope}/{f.scope}" if scope else f.scope
            defaults = _merge_defaults(defaults, f.defaults)
        if store is None:
            if _default_store is None:
                from .store import Store

                _default_store = Store()
            store = _default_store
        self.store, self.project, self.scope, self.defaults = store, project, scope, defaults


def current() -> Settings:
    return Settings()


class JobManager(_Context):
    """A store (``home``: default $NODUS_HOME or ~/.local/state/nodus) plus defaults.

    Usable as a context manager (everything inside uses it) or directly (``jm.submit(...)``).
    """

    def __init__(self, home: str | None = None, *, project: str | None = None, **defaults):
        from .store import Store

        self.store = Store(home)
        self._frame = _Frame("manager", store=self.store, defaults=_check_defaults(defaults))
        self._project = Project(project) if project else None

    def __enter__(self):
        super().__enter__()
        if self._project:
            self._project.__enter__()
        return self

    def __exit__(self, *exc):
        if self._project:
            self._project.__exit__(*exc)
        return super().__exit__(*exc)

    def _in(self, fn, *a, **kw):
        with self:
            return fn(*a, **kw)

    def submit(self, cmd, **kw) -> Job:
        return self._in(submit, cmd, **kw)

    def flow(self, spec, **kw) -> Job:
        return self._in(flow, spec, **kw)

    def job(self, ref) -> Job:
        return self._in(job, ref)

    def jobs(self, **kw) -> list[Job]:
        return self._in(jobs, **kw)

    def wait(self, js, **kw):
        return self._in(wait, js, **kw)

    def cancel(self, js):
        return self._in(cancel, js)

    def close(self) -> None:
        """Close this manager's store (its index connection)."""
        self.store.close()


class Project(_Context):
    """Jobs submitted inside belong to *name*; keyword args are defaults (tags, cwd, ...)."""

    def __init__(self, name: str, **defaults):
        from .jobspec import check_name

        check_name(name, "project")
        from .jobspec import check_project

        name = check_project(name)
        self.name = name
        self._frame = _Frame("project", project=name, defaults=_check_defaults(defaults))


class Scope(_Context):
    """A namespace inside the current project. Scopes nest: Scope("a") inside Scope("b") is
    ``b/a``. Bare names in conditions look in the current scope first, then outwards."""

    def __init__(self, name: str, **defaults):
        from .jobspec import check_scope

        self.name = check_scope(name)
        if not self.name:
            raise ValueError("a scope needs a name")
        self._frame = _Frame("scope", scope=self.name, defaults=_check_defaults(defaults))


# --------------------------------------------------------------------------- conditions


class Cond:
    """A launch condition. Combine with ``&``, ``|``, ``^``, ``~``."""

    __slots__ = ("node",)

    def __init__(self, node):
        self.node = node

    def __and__(self, other):
        return Cond(C.And((self.node, _node(other))))

    def __rand__(self, other):
        return Cond(C.And((_node(other), self.node)))

    def __or__(self, other):
        return Cond(C.Or((self.node, _node(other))))

    def __ror__(self, other):
        return Cond(C.Or((_node(other), self.node)))

    def __xor__(self, other):
        return Cond(C.Xor((self.node, _node(other))))

    def __rxor__(self, other):
        return Cond(C.Xor((_node(other), self.node)))

    def __invert__(self):
        return Cond(C.Not(self.node))

    def __bool__(self):
        raise TypeError("conditions cannot be used with and/or/not or in if; combine them with "
                        "& (and), | (or), ^ (xor), ~ (not), or nodus.AND/OR/XOR/NOT")

    def __str__(self):
        return C.unparse(self.node)

    def __repr__(self):
        return f"Cond({C.pretty(self.node)!r})"


def _ref(x) -> str:
    if isinstance(x, bool):
        raise TypeError("a job reference cannot be a bool")
    if isinstance(x, int):
        return str(int(x))
    if isinstance(x, str) and x.strip():
        return x.strip()
    raise TypeError(f"not a job reference: {x!r} (use a Job, an id, or a name like 'prep', 'sweep/prep' or '@proj/prep')")


def _node(x):
    if isinstance(x, Cond):
        return x.node
    if isinstance(x, bool):
        return C.Const(x)
    if isinstance(x, (Job, int)):
        return C.JobAtom("ok", _ref(x))
    if isinstance(x, str):
        return C.parse(x)
    raise TypeError(f"cannot use {x!r} in a condition")


def ok(x) -> Cond:
    """Condition: *x* (a job, reference or id) succeeded."""
    return Cond(C.JobAtom("ok", _ref(x)))


def failed(x) -> Cond:
    """Condition: *x* ended without success (failed, cancelled, lost...)."""
    return Cond(C.JobAtom("failed", _ref(x)))


def done(x) -> Cond:
    """Condition: *x* ended, whatever the outcome."""
    return Cond(C.JobAtom("done", _ref(x)))


def started(x) -> Cond:
    """Condition: *x* has started (its first attempt was launched)."""
    return Cond(C.JobAtom("started", _ref(x)))


def _when(t) -> float:
    if isinstance(t, datetime):
        return t.timestamp()
    if isinstance(t, (int, float)) and not isinstance(t, bool):
        return float(t)
    return C.parse_time(str(t), time.time())


def after(t) -> Cond:
    """True from time *t* on: 'HH:MM' (next occurrence), 'YYYY-MM-DD HH:MM', datetime, or epoch."""
    return Cond(C.TimeAtom("after", _when(t)))


def before(t) -> Cond:
    """True until time *t*: 'HH:MM' (next occurrence), 'YYYY-MM-DD HH:MM', datetime, or epoch."""
    return Cond(C.TimeAtom("before", _when(t)))


def delay(x, duration) -> Cond:
    """True once *x* has been true for *duration* without interruption: "90s", "5m", "1h30m",
    "2 days", or seconds. ``after("16:30") | delay(ok(a) & ok(b), "1m")`` starts at 16:30 or one
    minute after both succeed, whichever comes first. No job sleeps meanwhile."""
    from .util import parse_duration

    seconds = float(duration) if isinstance(duration, (int, float)) and not isinstance(duration, bool) \
        else parse_duration(str(duration))
    if seconds < 0:
        raise ValueError("delay(): the duration cannot be negative")
    return Cond(C.Delay(_node(x), seconds))


def NOT(x) -> Cond:  # noqa: N802 - mirrors the user's vocabulary
    """Condition: *x* is false (once it is known)."""
    return Cond(C.Not(_node(x)))


def AND(*xs) -> Cond:  # noqa: N802
    """Condition: all of *xs* are true."""
    return Cond(C.And(tuple(_node(x) for x in xs)) if len(xs) > 1 else _node(xs[0]))


def OR(*xs) -> Cond:  # noqa: N802
    """Condition: at least one of *xs* is true."""
    return Cond(C.Or(tuple(_node(x) for x in xs)) if len(xs) > 1 else _node(xs[0]))


def XOR(*xs) -> Cond:  # noqa: N802
    """Condition: exactly one of *xs* is true."""
    return Cond(C.Xor(tuple(_node(x) for x in xs)) if len(xs) > 1 else _node(xs[0]))


# --------------------------------------------------------------------------- jobs


class Job(int):
    """Handle to a job. It *is* its id (an int), with convenience methods."""

    store = None

    def __new__(cls, job_id: int, store=None):
        obj = super().__new__(cls, job_id)
        obj.store = store or current().store
        return obj

    @property
    def id(self) -> int:
        """The job's numeric id in its store."""
        return int(self)

    # str()/f-strings give the bare id, so f"ok({job})" and shell commands keep working
    def __str__(self):
        return int.__repr__(self)

    def __format__(self, spec):
        return format(int(self), spec)

    # ---- conditions: a Job in a condition means ok(job)
    ok = property(lambda self: ok(self), doc="Condition: this job succeeded (for when=).")
    failed = property(lambda self: failed(self), doc="Condition: this job ended without success.")
    done = property(lambda self: done(self), doc="Condition: this job ended.")
    started = property(lambda self: started(self), doc="Condition: this job started.")
    stalled = property(lambda self: Cond(C.CheckAtom(_ref(self), "", "stalled")),
                       doc="Condition: this job has been stalled (silent longer than its stall_after).")

    def entered(self, state: str) -> "Cond":
        """Condition: this job has entered *state* (``nodus.state("ready")`` inside it)."""
        if not isinstance(state, str) or not state.strip():
            raise ValueError(f"a state is a non-empty name, not {state!r}")
        return Cond(C.CheckAtom(_ref(self), state.strip(), "state"))

    def __and__(self, other):
        return ok(self) & other

    def __rand__(self, other):
        return other & ok(self) if isinstance(other, Cond) else Cond(C.And((_node(other), ok(self).node)))

    def __or__(self, other):
        return ok(self) | other

    def __ror__(self, other):
        return Cond(C.Or((_node(other), ok(self).node)))

    def __xor__(self, other):
        return ok(self) ^ other

    def __rxor__(self, other):
        return Cond(C.Xor((_node(other), ok(self).node)))

    def __invert__(self):
        return ~ok(self)

    def __bool__(self):
        raise TypeError("a Job cannot be used with and/or/not or in if (that would ignore its state); "
                        "use & | ^ ~ to build conditions, or job.state / job.wait()")

    # ---- inspection and control
    @property
    def spec(self) -> dict:
        """The job's recorded specification (command, directory, conditions, limits...)."""
        return self.store.spec(int(self))

    @property
    def name(self) -> str | None:
        """The job's name, if it has one."""
        return self.spec.get("name")

    def status(self) -> dict:
        return self.store.refresh(int(self))

    @property
    def state(self) -> str:
        """The job's current state, re-evaluated from its records."""
        return self.status()["state"]

    @property
    def priority(self) -> int:
        """The job's admission priority (higher starts first)."""
        return self.store.priority(int(self))

    def set_priority(self, n: int) -> str:
        """Change the priority while the job waits (a flow: its waiting tasks)."""
        from . import api

        return api.set_priority([int(self)], n, self.store)[0][1]

    @property
    def alloc(self) -> dict:
        """Resources the latest attempt was given: {'gpu': {'n': 2, 'devices': ['0', '1']}}."""
        r = self.store.db.execute("SELECT alloc FROM jobs WHERE id=?", (int(self),)).fetchone()
        return json.loads(r["alloc"]) if r and r["alloc"] else {}

    @property
    def queue(self) -> str | None:
        """Why a ready job is still waiting (no free slot, flow at max_parallel), else None."""
        r = self.store.db.execute("SELECT queue FROM jobs WHERE id=?", (int(self),)).fetchone()
        return r["queue"] if r else None

    def wait(self, timeout: float | None = None) -> dict:
        from . import api

        return api.wait([int(self)], self.store, timeout=timeout)[int(self)]

    def cancel(self) -> str:
        from . import api

        return api.cancel([int(self)], self.store)[0][1]

    def rerun(self, ignore_condition: bool = False) -> str:
        """Request a new attempt; it goes through admission like a new job. Returns the state
        (``waiting`` until admitted). See :func:`nodus.api.rerun` for the rules."""
        from . import api

        return api.rerun(int(self), self.store, ignore_condition=ignore_condition)["state"]

    @property
    def observation(self) -> dict:
        """An observed job's identity per attempt, ancestry, liveness, accounting and outcome."""
        from . import api

        return api.observation(int(self), self.store)

    def unobserve(self) -> str:
        """Stop observing (an adopted job); the process is not touched."""
        from . import api

        return api.unobserve([int(self)], self.store)[0][1]

    @property
    def log_path(self) -> str | None:
        """The latest attempt's output file, if the job has run."""
        atts = self.store.attempts(int(self))
        from .jobfiles import log_path

        return log_path(os.path.join(self.store.attempt_dir(int(self), atts[-1]), "output.log")) if atts else None

    def logs(self) -> str:
        """The latest attempt's output (refused under NODUS_NO_LOGS)."""
        from . import policy

        policy.guard_logs()
        p = self.log_path
        if not p or not os.path.exists(p):
            return ""
        if p.endswith(".gz"):  # a packed job's log
            from .jobfiles import read_text

            return read_text(p)
        with open(p, errors="replace") as f:
            return f.read()

    def children(self) -> list[Job]:
        """Tasks of a flow."""
        return [Job(k, self.store) for k in self.store.children(int(self))]

    def __repr__(self):
        r = self.store.db.execute("SELECT state FROM jobs WHERE id=?", (int(self),)).fetchone()
        if not r:
            return f"Job({int(self)})"
        return f"Job({int(self)}, {self.store.ref_of(int(self))!r}, {r['state']})"

    @property
    def ref(self) -> str:
        """Absolute reference, e.g. '@vision/sweep/train'."""
        return self.store.ref_of(int(self))


def _when_list(when) -> list[str]:
    if when is None:
        return []
    if isinstance(when, (list, tuple)):
        return [w for x in when for w in _when_list(x)]
    if isinstance(when, (Cond, Job, bool)) or (isinstance(when, int)):
        return [C.unparse(_node(when))]
    if isinstance(when, str):
        return [when]
    raise TypeError(f"when= takes a condition, a Job, a string or a list of them, not {type(when).__name__}")


def submit(cmd, *, name: str | None = None, when=None, after=None, project: str | None = None,
           scope: str | None = None, also_log=None, **options) -> Job:
    """Submit a command (list = argv, str = shell). Returns a :class:`Job`.

    *also_log*: another file (or a list) the job writes its output to, e.g. a tool's own log;
    ``nodus logs JOB --file 1`` reads it. It may not exist yet.

    Options (also settable as defaults on JobManager/Project/Scope): cwd, tags, time_limit,
    grace, tier, allow_daemons, env (extra variables), shell, and the limits cpu_limit ("40h"),
    memory_max ("8G"), cpus (12) and pin_cpus ("0-7" or [0, 1]); stall_after ("10m": shown as
    stalled after that long without a progress line), primary (what compact views show) and
    metric_spec ("loss:min,plateau=0.1%/20", or a list).
    """
    from .jobspec import submit_command

    ctx = current()
    opts = _merge_defaults(ctx.defaults, _check_defaults(options))
    afters = after if isinstance(after, (list, tuple)) else ([] if after is None else [after])
    jid = submit_command(
        ctx.store, cmd, shell=bool(opts.get("shell", False)), cwd=opts.get("cwd"),
        project=project or ctx.project, scope=scope if scope is not None else ctx.scope, name=name,
        tags=opts.get("tags", ()), when=_when_list(when), after=[("ok", _ref(a)) for a in afters],
        time_limit=opts.get("time_limit"), grace=opts.get("grace", 30.0), tier=opts.get("tier"),
        allow_daemons=bool(opts.get("allow_daemons", False)), env_overrides=opts.get("env"),
        priority=opts.get("priority", 0), slots=opts.get("slots", 1), needs=opts.get("needs"),
        within_window=bool(opts.get("within_window", False)),
        also_log=[also_log] if isinstance(also_log, str) else list(also_log or ()),
        cpu_limit=opts.get("cpu_limit"), memory_max=opts.get("memory_max"), cpus=opts.get("cpus"),
        pin_cpus=opts.get("pin_cpus"), stall_after=opts.get("stall_after"), primary=opts.get("primary"),
        metric_spec=opts.get("metric_spec"),
    )
    return Job(jid, ctx.store)


def adopt(pid: int, *, job=None, external_id=None, external_attempt=None, name: str | None = None,
          project: str | None = None, scope: str | None = None, completion_file: str | None = None,
          completion_map: str | None = None, log: str | None = None, progress_from: str | None = None,
          progress_regex: str | None = None, progress_file: str | None = None, progress_format: str | None = None,
          progress_map: str | None = None, tags=(), no_log: bool = False, blind: bool = False,
          sample_every: float | None = None) -> Job:
    """Register an observation of a running process nodus did not start (see ``nodus adopt --help``).
    nodus never signals, schedules or retries it, and registering starts nothing. *job* or
    *external_id*: add it as the next attempt of that observed job. *no_log*: never look for,
    record or read its output (``--no-log``). *blind*: also no command, directory or git details,
    and only numbers from progress (``--blind``; see docs/confidentiality.md). *sample_every*:
    seconds between usage samples of the process tree (default 2; ``--sample-every``)."""
    from .adoption import adopt as _adopt
    from .adoption import check_completion, check_progress

    ctx = current()
    jid = _adopt(ctx.store, int(pid), job=int(job) if job is not None else None, external_id=external_id,
                 external_attempt=external_attempt, project=project or ctx.project,
                 scope=scope if scope is not None else ctx.scope, name=name, tags=tags,
                 completion=check_completion(completion_file, completion_map), log=log,
                 progress=check_progress(progress_from, progress_regex, progress_file, progress_format, progress_map),
                 tier=ctx.defaults.get("tier"), no_log=no_log, blind=blind, sample_every=sample_every)
    return Job(jid, ctx.store)


def observations(project: str | None = None, active: bool = False) -> list[dict]:
    """Observed jobs: identity of each attempt, ancestry, liveness, accounting, outcome."""
    from . import api

    ctx = current()
    return api.observations(ctx.store, project=project, active=active)


def unobserve(jobs) -> list[tuple[int, str]]:
    """Stop observing (forget the watch); the processes are not touched."""
    from . import api

    ctx = current()
    jobs = jobs if isinstance(jobs, (list, tuple)) else [jobs]
    return api.unobserve([int(j) for j in jobs], ctx.store)


def blinded_view(project: str | None = None, home: str | None = None) -> list[dict]:
    """The allowlist view (``nodus blinded``): opaque ids, liveness, counters, usage. No effects:
    it opens no store (pass *home*, or it uses the current manager's, else the default)."""
    from . import blinded
    from .store import default_home

    homes = [f.store.home for f in _stack.get() if getattr(f, "store", None) is not None]
    return blinded.view(home or (homes[-1] if homes else default_home()), project=project)


def notifications(unacknowledged: bool = True) -> list[dict]:
    """Local notifications recorded in this store, oldest first (`nodus notify`). Read-only."""
    from . import api

    return api.notifications(current().store, unacknowledged=unacknowledged)


def acknowledge(event_ids) -> list[tuple[str, str]]:
    """Acknowledge notifications by id or unique prefix (`nodus notify ack`). Idempotent."""
    from . import api

    ids = event_ids if isinstance(event_ids, (list, tuple)) else [event_ids]
    return api.acknowledge(ids, current().store)


def flow(spec, *, name: str | None = None, project: str | None = None, scope: str | None = None,
         max_parallel: int | None = None, tier: str | None = None, cwd: str | None = None,
         priority: int | None = None) -> Job:
    """Submit a flow: a dict (same schema as the TOML/JSON files) or TOML/JSON text."""
    from .jobspec import submit_flow

    ctx = current()
    fid = submit_flow(ctx.store, spec, project=project or ctx.project, name=name,
                      scope=scope if scope is not None else ctx.scope, max_parallel=max_parallel,
                      tier=tier or ctx.defaults.get("tier"), cwd=cwd or ctx.defaults.get("cwd"),
                      priority=priority if priority is not None else ctx.defaults.get("priority"))
    return Job(fid, ctx.store)


def job(ref) -> Job:
    """Look a job up by id or name (``prep``, ``sweep/prep``, ``@proj/sweep/prep``, ``flow/train:0``)."""
    from .store import StoreError

    ctx = current()
    ids = ctx.store.resolve_ref(_ref(ref), ctx.project, ctx.scope)
    if len(ids) != 1:
        raise StoreError(f"{ref!r} matches {len(ids)} jobs; use jobs() or a more specific name")
    return Job(ids[0], ctx.store)


def jobs(*, project: str | None = None, scope: str | None = None, state: str | None = None,
         name: str | None = None, include_tasks: bool = False, limit: int | None = None) -> list[Job]:
    """Jobs in the store, oldest first. Defaults to the current project/scope context."""
    ctx = current()
    project = (project or ctx.project or "").removeprefix("@") or None
    scope = scope if scope is not None else (ctx.scope or None)
    q, args = "SELECT id FROM jobs WHERE 1=1", []
    if not include_tasks:
        q += " AND parent IS NULL"
    if project:
        q += " AND project=?"
        args.append(project)
    if scope:
        q += " AND (scope=? OR scope LIKE ?)"
        args += [scope, scope + "/%"]
    if state:
        q += " AND state=?"
        args.append(state)
    if name:
        q += " AND name=?"
        args.append(name)
    q += " ORDER BY id"
    rows = [r["id"] for r in ctx.store.db.execute(q, args)]
    if limit:
        rows = rows[-limit:]
    return [Job(i, ctx.store) for i in rows]


def _store_for(js):
    for j in js:
        if isinstance(j, Job) and j.store is not None:
            return j.store
    return current().store


def _ids(js, store) -> list[int]:
    out = []
    for j in js:
        if isinstance(j, int) and not isinstance(j, bool):
            out.append(int(j))
        else:
            out += store.resolve_ref(_ref(j), current().project, current().scope)
    return out


def wait(js, timeout: float | None = None) -> dict[int, dict]:
    """Wait for jobs (Jobs, ids or names). Returns {id: status}."""
    from . import api

    js = [js] if isinstance(js, (int, str)) else list(js)
    store = _store_for(js)
    return api.wait(_ids(js, store), store, timeout=timeout)


def cancel(js) -> list[tuple[int, str]]:
    """Cancel jobs (ids, references or Job objects); observed jobs are refused. Returns (id, outcome) pairs."""
    from . import api

    js = [js] if isinstance(js, (int, str)) else list(js)
    store = _store_for(js)
    return api.cancel(_ids(js, store), store)


def status(j) -> dict:
    """A job's full status: state, evidence, attempt, times, usage."""
    store = _store_for([j])
    return store.refresh(_ids([j], store)[0])


__all__ = ["JobManager", "Project", "Scope", "Job", "Cond", "submit", "flow", "job", "jobs", "wait",
           "cancel", "status", "ok", "failed", "done", "started", "after", "before", "NOT", "AND", "OR",
           "XOR", "S"]


def set_slots(n: int | None, *, project: str | None = None) -> dict[str, int]:
    """Limit how many jobs run at once: store-wide, or for one project (n=None removes the limit).
    Returns all limits ({'': store-wide, 'project': ...})."""
    from . import pools as SL
    from .scheduler import tick

    ctx = current()
    out = SL.set_limit(ctx.store, n, project)
    tick(ctx.store)
    return out


def set_project(name: str, *, observe: str, note: str | None = None) -> dict:
    """Set how ``adopt`` observes *name*'s processes at least: "normal", "no-log" or "blind".
    A floor: adoption is never less strict. Returns the project's settings, with their history."""
    from . import projects as P

    return P.set_observe(current().store, name, observe, note)


def project_settings() -> dict[str, dict]:
    """Every project's settings ({project: {"observe": ..., "history": [...]}})."""
    from . import projects as P

    return P.settings(current().store)


def slots() -> list[dict]:
    """Slot pools: [{'pool', 'label', 'limit', 'used', 'queued'}, ...]."""
    from . import pools as SL

    return SL.summary(current().store)


def add_resource(name: str, capacity: int | None = None, *, devices=None, env: str | None = None,
                 windows=None, on_close: str | None = None) -> dict:
    """Define (or update) a named resource jobs can need: ``add_resource("gpu", devices=[0, 1],
    env="CUDA_VISIBLE_DEVICES")``, ``add_resource("vivado", 2)``,
    ``add_resource("zcu104", 1, windows=["MO-FR 14:00-18:00"], on_close="stop")``."""
    from . import registry as R
    from .scheduler import tick

    ctx = current()
    out = R.define(ctx.store, name, capacity, devices=devices, env=env, windows=windows, on_close=on_close)
    tick(ctx.store)
    return out


def remove_resource(name: str) -> None:
    """Remove a named resource definition (`nodus resource rm`)."""
    from . import registry as R

    R.remove(current().store, name)


def resources() -> list[dict]:
    """[{'name', 'capacity', 'used', 'queued', 'devices', 'held', 'windows', 'open', 'change', ...}]"""
    import time as _time

    from . import registry as R

    return R.summary(current().store, _time.time())


# --------------------------------------------------------------------------- progress (inside a job)


def progress(value: float | None = None, total: float | None = None, *, step: str | None = None,
             message: str | None = None, weight: float | None = None) -> bool:
    """Report progress from inside a job. ``progress(0.42)`` is a fraction; ``progress(3, 10)``
    counts; ``step="train"`` names the milestone (moving to another one closes the current).
    Outside nodus it does nothing and returns False, so scripts run the same without it."""
    from . import milestones as MS

    if total is not None:
        return MS.write(None, {"step": step, "done": value, "total": total, "message": message, "weight": weight})
    return MS.write(None, {"step": step, "progress": value, "message": message, "weight": weight})


def check(name: str, result, message: str | None = None) -> bool:
    """Record a named check and its result from inside a job: ``nodus.check("case1", True)``, or a
    word (``"pass"``, ``"fail"``, ``"skip"``, or the driver's own). Shown beside the job's state, even
    when the job then fails. Checking the same name again replaces its result. Outside nodus it
    does nothing and returns False."""
    from . import milestones as MS

    if MS.check_result(result) is None:
        raise ValueError(f"a check's result is True/False or a word, not {result!r}")
    ok = MS.write(None, {"check": name, "result": result, "message": message})
    MS.notify(None)
    return ok


def state(name: str) -> bool:
    """Report the job's current state from inside it: ``nodus.state("fetching")``. A state may
    change back and repeat (idle, fetching, idle, ...); nodus shows the time spent in it, and
    ``state(JOB, "ready")`` conditions wait for it. Outside nodus it does nothing and returns False."""
    from . import milestones as MS

    if not isinstance(name, str) or not name.strip():
        raise ValueError(f"a state is a non-empty name, not {name!r}")
    ok = MS.write(None, {"state": name.strip()})
    MS.notify(None)
    return ok


def cycle(count: int | None = None) -> bool:
    """One more cycle done (``nodus.cycle()``), or the absolute count (``nodus.cycle(1234)``), for
    jobs that loop without an end. nodus shows the count, the last cycle's duration and the rate."""
    from . import milestones as MS

    if count is not None and (isinstance(count, bool) or not isinstance(count, (int, float)) or count < 0):
        raise ValueError(f"a cycle count is a number of cycles, not {count!r}")
    return MS.write(None, {"cycle": 1} if count is None else {"cycles": int(count)})


def beat() -> bool:
    """Say the job is alive. Any other progress report also counts; see submit's stall_after."""
    from . import milestones as MS

    return MS.write(None, {"beat": 1})


def gauge(name: str, value: float) -> bool:
    """A named level that goes up and down (``nodus.gauge("queue", 42)``); never turned into a
    fraction or a finish estimate."""
    from . import milestones as MS

    if not isinstance(name, str) or not name.strip():
        raise ValueError(f"a gauge needs a name, not {name!r}")
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"a gauge's value is a number, not {value!r}")
    return MS.write(None, {"gauge": name.strip(), "value": value})


def metric(name: str, value: float) -> bool:
    """Report a named number from inside a job: ``nodus.metric("loss", 0.231)``. nodus keeps the
    last and best values, the trend and a short history; see :func:`metric_spec`. Outside nodus it
    does nothing and returns False."""
    from . import milestones as MS

    if not isinstance(name, str) or not name.strip() or any(c.isspace() for c in name.strip()):
        raise ValueError(f"a metric needs a name without spaces, not {name!r}")
    if isinstance(value, bool) or not isinstance(value, (int, float)) or value != value:
        raise ValueError(f"a metric's value is a number, not {value!r}")
    ok = MS.write(None, {"metric": name.strip(), "value": value})
    MS.notify(None)
    return ok


def metric_spec(name: str, goal: str | None = None, *, target: float | None = None, plateau: str | None = None,
                smooth: int | None = None) -> bool:
    """Declare how to read a metric: ``nodus.metric_spec("loss", "min", target=0.05,
    plateau="0.1%/20")``, or the spec as one string, ``nodus.metric_spec("loss:min,plateau=0.1%/20")``.
    ``goal`` is min or max (which way is better); ``plateau="R/N"``: improved by less than R (``0.1%``
    or an absolute ``0.001``) over the last N points; ``smooth=W``: use the median of the last W
    values for noisy metrics. It overrides a spec given at submit."""
    from . import metrics as MT
    from . import milestones as MS

    if ":" in name and goal is None and target is None and plateau is None and smooth is None:
        name, spec = MT.parse_spec(name)
    else:
        spec = MT.check_spec(goal, target, plateau, smooth)
    ok = MS.write(None, {"metric_spec": name.strip(), **{k: v for k, v in spec.items() if v is not None}})
    MS.notify(None)
    return ok


def steps(*names, parallel: bool = False, **weights) -> bool:
    """Declare the milestones up front, so the ones not started yet show too:
    ``nodus.steps("prep", "train", "eval")``, or with weights ``nodus.steps(prep=1, train=5)``.
    ``parallel=True``: they run side by side (as many at a time as are seen running), so reporting
    one does not close the others, and the estimate fills that many slots."""
    from . import milestones as MS

    items = [n for n in names] + [{"name": k, "weight": v} for k, v in weights.items()]
    return MS.write(None, {"steps": items, **({"parallel": True} if parallel else {})})


def track(iterable, total: int | None = None, *, step: str | None = None, every: float = 0.5):
    """Wrap a loop, like tqdm: reports i/total at most every *every* seconds, and at the end."""
    from . import milestones as MS

    if total is None:
        try:
            total = len(iterable)
        except TypeError:
            total = None
    if not os.environ.get(MS.ENV):
        yield from iterable
        return
    last = 0.0
    i = 0
    MS.write(None, {"step": step, "done": 0, "total": total})
    for i, x in enumerate(iterable, 1):
        yield x
        now = time.monotonic()
        if now - last >= every:
            MS.write(None, {"step": step, "done": i, "total": total})
            last = now
    MS.write(None, {"step": step, "done": i, "total": total or i})
