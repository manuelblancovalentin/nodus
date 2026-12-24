"""Progress and milestones, reported by the job itself.

Every attempt gets ``$NODUS_PROGRESS``: a file (``attempts/N/progress.jsonl``) the job appends lines
to. nodus only reads it. One line per update, JSON or a short text form::

    {"progress": 0.42}                       a fraction (0..1)
    {"done": 3, "total": 10}                 counts (total can be sent once and kept)
    {"step": "train", "done": 3, "total": 10, "message": "epoch 3"}
    {"steps": ["prep", "train", "eval"]}     declare the milestones up front (optional)
    {"steps": [{"name": "train", "weight": 5}, "eval"]}
    {"check": "case1", "result": "pass"}     a named check and its result (pass, fail, skip, or a word)

    0.42        42%        3/10        train 3/10        train 42%        (text forms)

Kinds for jobs without an end (0.4.0), each on a line of its own, never with the keys above (so
0.3.0, which ignores lines without them, reads files that contain them)::

    {"state": "fetching"}                    the current state: may change back and repeat
    {"cycle": 1}       {"cycles": 1234}      one more cycle done, or an absolute count
    {"beat": 1}                              alive (every line of any kind also counts)
    {"gauge": "queue", "value": 42}          a level that goes up and down
    {"primary": "state"}                     what compact views show: progress, state, cycles, a gauge
                                             or a metric
    {"metric": "loss", "value": 0.231}       a named number over time (see ``metrics``)
    {"metric_spec": "loss", "goal": "min", "target": 0.05, "plateau": "0.1%/20", "smooth": 5}

    state=fetching    cycle    cycle=1234    beat    gauge queue=42    metric loss=0.231
                                                     (text forms; the last word is never a number)

A line without ``step`` updates the current milestone. A job that never names one has a single,
unnamed milestone: the same model, one level. Moving to another milestone closes the current one
(it then counts as complete, and shows what it last reported if that was short of its total).
Overall progress is the weighted mean of the milestones (declared ones that never started count
as 0; weights default to 1).

Times are optional (``"t"``, epoch seconds); the helpers add them. Unreadable lines are skipped.
"""

from __future__ import annotations

import json
import os
import re
import time

FILE = "progress.jsonl"
ENV = "NODUS_PROGRESS"


# --------------------------------------------------------------------------- reading


def new_state(metric_specs: dict | None = None) -> dict:
    """*metric_specs*: {name: spec} declared at submit; the job's own (in the file) win."""
    return {"milestones": [], "current": None, "updated": None, "lines": 0, "checks": [],
            "state": None, "cycles": None, "gauges": {}, "primary": None, "kinds": [],
            "first_t": None, "last_t": None, "max_gap": None, "beats": 0, "early_untimed": False,
            "metrics": {}, "parallel": False, "max_running": {}, "otrace": [], "declared": False,
            "metric_specs": {k: (v, "submit") for k, v in (metric_specs or {}).items()}}


# Bounds on what is kept in memory per job (the file itself is the job's and is never rewritten).
MAX_CHANGES = 64        # recent state changes, with their times
MAX_STATES = 256        # distinct state names ever entered (exact below this, for state())
MAX_DURATIONS = 64      # recent cycle durations, for the rate
MAX_TRACE = 128         # (time, fraction) points kept per step and for the whole job (estimates)
OTRACE_EVERY_S = 5.0    # the whole job's fraction is sampled at most this often
MAX_GAUGES = 64         # gauge names
NAME_LEN = 80

_KEYS = ("state", "cycle", "cycles", "beat", "gauge", "primary", "metric", "metric_spec")
_TEXT_KV = re.compile(r"^(state|cycle)=(\S.*)$")
_TEXT_GAUGE = re.compile(r"^(gauge|metric)\s+(\S+)=(\S+)$")


_RESULTS = {"pass": "passed", "passed": "passed", "ok": "passed", "success": "passed", "succeeded": "passed",
            "fail": "failed", "failed": "failed", "failure": "failed", "error": "failed",
            "skip": "skipped", "skipped": "skipped"}


def check_result(word) -> str | None:
    """A check's result: passed, failed or skipped, or the driver's own word (short); None if not one."""
    if isinstance(word, bool):
        return "passed" if word else "failed"
    if not isinstance(word, str) or not word.strip():
        return None
    w = word.strip()
    return _RESULTS.get(w.lower(), w[:40])


def _milestone(st: dict, name: str, declared: bool = False) -> dict:
    for m in st["milestones"]:
        if m["name"] == name:
            return m
    if not declared:  # the implicit milestone gives way to named ones once they appear
        st["milestones"] = [m for m in st["milestones"] if m["name"] or _has_data(m)]
    m = {"name": name, "done": None, "total": None, "fraction": None, "weight": 1.0, "closed": False,
         "started": None, "updated": None, "message": None, "trace": [], "ended": None, "switched": False}
    st["milestones"].append(m)
    return m


def _has_data(m: dict) -> bool:
    return m["done"] is not None or m["fraction"] is not None or m["total"] is not None


def _text_kind(line: str) -> dict | None:
    """The 0.4.0 text forms (none of which 0.3.0 reads: no number as the last word)."""
    if line in ("beat", "cycle"):
        return {line: 1}
    m = _TEXT_KV.match(line)
    if m:
        if m.group(1) == "state":
            return {"state": m.group(2).strip()}
        try:
            return {"cycles": float(m.group(2))}
        except ValueError:
            return None
    m = _TEXT_GAUGE.match(line)
    if m:
        try:
            return {m.group(1): m.group(2), "value": float(m.group(3))}
        except ValueError:
            return None
    return None


def parse_line(line: str) -> dict | None:
    line = line.strip()
    if not line:
        return None
    kind = _text_kind(line)
    if kind is not None:
        return kind
    if line.startswith("{"):
        try:
            ev = json.loads(line)
        except ValueError:
            return None
        return ev if isinstance(ev, dict) else None
    step, _, value = line.rpartition(" ")
    ev: dict = {"step": step.strip()} if step.strip() else {}
    try:
        if value.endswith("%"):
            ev["progress"] = float(value[:-1]) / 100
        elif "/" in value:
            d, t = value.split("/", 1)
            ev["done"], ev["total"] = float(d), float(t)
        else:
            ev["progress"] = float(value)
    except ValueError:
        return None
    return ev


def _num_ok(x) -> bool:
    return isinstance(x, (int, float)) and not isinstance(x, bool) and x == x and abs(x) != float("inf")


def _seen(st: dict, kind: str) -> None:
    if kind not in st["kinds"]:
        st["kinds"].append(kind)


def _activity(st: dict, t: float | None, timed: bool = True) -> None:
    """Every line is a heartbeat: keep the first and last times and the longest silence between.
    A line without its own time only moves the last time (to when the file was read, an upper
    bound): read again from scratch, every such line gets that one time, which says nothing about
    the silences between them."""
    if t is None:
        return
    if not timed:
        st["last_t"] = t if st["last_t"] is None else max(st["last_t"], t)
        if st["first_t"] is None:
            st["early_untimed"] = True  # the silence before the first timed line is not known
        return
    if st["last_t"] is not None and t > st["last_t"]:
        gap = t - st["last_t"]
        if st["max_gap"] is None or gap > st["max_gap"][0]:
            st["max_gap"] = (gap, st["last_t"])
    if st["first_t"] is None:
        st["first_t"] = t
    st["last_t"] = t if st["last_t"] is None else max(st["last_t"], t)


def _apply_kind(st: dict, ev: dict, t: float | None) -> bool:
    """The kinds for jobs without an end. True if *ev* was one of them."""
    done = False
    if isinstance(ev.get("state"), str) and ev["state"].strip():
        name = ev["state"].strip()[:NAME_LEN]
        cur = st["state"]
        if cur is None:
            cur = st["state"] = {"name": None, "since": None, "changes": [], "entered": [], "count": 0}
        if cur["name"] != name:
            cur["name"], cur["since"] = name, t
            cur["count"] += 1
            cur["changes"] = (cur["changes"] + [[t, name]])[-MAX_CHANGES:]
            if name not in cur["entered"] and len(cur["entered"]) < MAX_STATES:
                cur["entered"].append(name)
        _seen(st, "state")
        done = True
    add, absolute = ev.get("cycle"), ev.get("cycles")
    if (add is True or _num_ok(add)) or _num_ok(absolute):
        cy = st["cycles"]
        if cy is None:
            cy = st["cycles"] = {"count": 0, "last_t": None, "last_s": None, "durations": []}
        if _num_ok(absolute):
            cy["count"] = max(0, int(absolute))
        else:
            cy["count"] += 1 if add is True else max(0, int(add))
        if t is not None:
            if cy["last_t"] is not None and t >= cy["last_t"]:
                cy["last_s"] = t - cy["last_t"]
                cy["durations"] = (cy["durations"] + [cy["last_s"]])[-MAX_DURATIONS:]
            cy["last_t"] = t
        _seen(st, "cycles")
        done = True
    if isinstance(ev.get("gauge"), str) and ev["gauge"].strip() and _num_ok(ev.get("value")):
        name, v = ev["gauge"].strip()[:NAME_LEN], float(ev["value"])
        g = st["gauges"].get(name)
        if g is None and len(st["gauges"]) < MAX_GAUGES:
            g = st["gauges"][name] = {"value": v, "t": t, "min": v, "max": v}
            _seen(st, "gauge:" + name)
        if g is not None:
            g.update(value=v, t=t, min=min(g["min"], v), max=max(g["max"], v))
        done = True
    if ev.get("beat") is not None and ev.get("beat") is not False:
        st["beats"] += 1
        done = True
    if isinstance(ev.get("primary"), str) and ev["primary"].strip():
        st["primary"] = ev["primary"].strip()[:NAME_LEN]
        done = True
    if isinstance(ev.get("metric_spec"), str) and ev["metric_spec"].strip():
        from . import metrics as MT

        name, spec = ev["metric_spec"].strip()[:NAME_LEN], MT.spec_from_event(ev)
        if spec is not None:
            st["metric_specs"][name] = (spec, "job")
            if name in st["metrics"]:
                MT.set_spec(st["metrics"][name], spec, "job")
        done = True
    if isinstance(ev.get("metric"), str) and ev["metric"].strip() and _num_ok(ev.get("value")):
        from . import metrics as MT

        name = ev["metric"].strip()[:NAME_LEN]
        m = st["metrics"].get(name)
        if m is None and len(st["metrics"]) < MT.MAX_METRICS:
            spec, src = st["metric_specs"].get(name, (None, None))
            m = st["metrics"][name] = MT.new(spec, src)
            _seen(st, "metric:" + name)
        if m is not None:
            MT.point(m, float(ev["value"]), t)
        done = True
    return done


def apply(st: dict, ev: dict, t_default: float | None = None) -> None:
    """Fold one event into the state. *t_default*: the time to count an untimed line as written
    (the file's modification time when it was read), for heartbeats and states only."""
    t = ev.get("t") if _num_ok(ev.get("t")) else None
    st["lines"] += 1
    _activity(st, t if t is not None else t_default, timed=t is not None)
    if any(k in ev for k in _KEYS) and _apply_kind(st, ev, t if t is not None else t_default):
        return
    if isinstance(ev.get("check"), str) and ev["check"].strip():
        name, res = ev["check"].strip()[:120], check_result(ev.get("result"))
        if res is None:
            return
        checks = [c for c in st.setdefault("checks", []) if c["name"] != name]
        checks.append({"name": name, "result": res, "t": t,
                       "message": ev["message"][:200] if isinstance(ev.get("message"), str) else None})
        st["checks"] = checks
        st["updated"] = t or st["updated"]
        return
    if ev.get("parallel") is True:
        st["parallel"] = True
    if isinstance(ev.get("steps"), list):
        st["declared"] = True
        for s in ev["steps"]:
            name, weight = (s.get("name"), s.get("weight")) if isinstance(s, dict) else (s, None)
            if not isinstance(name, str) or not name:
                continue
            m = _milestone(st, name, declared=True)
            if isinstance(weight, (int, float)) and weight > 0:
                m["weight"] = float(weight)
            if isinstance(s, dict) and isinstance(s.get("total"), (int, float)):
                m["total"] = float(s["total"])
        st["milestones"] = [m for m in st["milestones"] if m["name"] or _has_data(m)]
    keys = ("progress", "done", "total", "message")
    if "step" not in ev and not any(k in ev for k in keys):
        return
    _seen(st, "progress")
    name = ev.get("step")
    name = name if isinstance(name, str) else None
    cur = st["current"]
    if name is None:
        m = next((x for x in st["milestones"] if x["name"] == cur), None) if cur is not None else None
        if m is None:  # nothing named yet: the implicit milestone (or the first declared one)
            m = st["milestones"][0] if st["milestones"] else _milestone(st, "")
    else:
        m = _milestone(st, name)
    if m["name"] != cur:
        if m["switched"] and (fraction(m) or 0.0) < 1.0:
            st["parallel"] = True  # a step another one closed came back: they run side by side
        if not st["parallel"]:
            for x in st["milestones"]:
                if x["name"] == cur and not x["closed"]:
                    x["closed"] = x["switched"] = True
                    if x["ended"] is None and t is not None:
                        x["ended"] = t
        st["current"] = m["name"]
        if m["switched"] and st["parallel"]:
            m["ended"] = None
        m["closed"] = m["switched"] = False
        m["started"] = m["started"] or t
    for k in ("done", "total"):
        if isinstance(ev.get(k), (int, float)) and not isinstance(ev.get(k), bool):
            m[k] = float(ev[k])
            if k == "done":
                m["fraction"] = None  # counts win over an older fraction
    if isinstance(ev.get("progress"), (int, float)) and not isinstance(ev.get("progress"), bool):
        m["fraction"] = min(1.0, max(0.0, float(ev["progress"])))
    if isinstance(ev.get("message"), str):
        m["message"] = ev["message"][:200]
    if isinstance(ev.get("weight"), (int, float)) and ev["weight"] > 0:
        m["weight"] = float(ev["weight"])
    m["updated"] = t or m["updated"]
    st["updated"] = t or st["updated"]
    f = fraction(m)
    if st["parallel"] and m["name"] != cur:  # a step (re)started: how many like it run at once
        from .forecast import family_key

        k = family_key(m)
        n = sum(1 for x in st["milestones"] if _active(x) and family_key(x) == k) + (0 if _active(m) else 1)
        st["max_running"][k] = max(st["max_running"].get(k, 0), n)
    if t is not None and f is not None:
        _trace_add(m["trace"], t, f, MAX_TRACE)
        if f >= 1.0 and m["ended"] is None:
            m["ended"] = t
        ot = st["otrace"]
        if not ot or t - ot[-1][0] >= OTRACE_EVERY_S:
            o = overall(st)
            if o is not None:
                _trace_add(ot, t, o, MAX_TRACE)


def _active(m: dict) -> bool:
    f = fraction(m)
    return bool(m["trace"]) and not m["closed"] and m["ended"] is None and (f is None or f < 1.0)


def _trace_add(trace: list, t: float, f: float, cap: int) -> None:
    """Keep a step's (time, fraction) history for the estimates, at most *cap* points spread evenly
    over its time: a point closer than span/cap to the one before the last replaces the last one
    (the last point is always the latest report), and when full every other point goes. A job
    reporting every second keeps its whole run, not the first point and the last few minutes."""
    if trace and t < trace[-1][0]:
        return
    if trace and trace[-1][1] == f and len(trace) >= 2 and trace[-2][1] == f:
        trace[-1] = (t, f)  # a repeat: keep only when it was last said
        return
    if len(trace) >= 3 and t - trace[-2][0] < (t - trace[0][0]) / cap:
        trace[-1] = (t, f)
        return
    trace.append((t, f))
    if len(trace) > cap:
        trace[1:-1] = trace[1:-1][1::2]


def fraction(m: dict) -> float | None:
    """A milestone's own fraction (what it reported), or None when it gave no measure."""
    if m["fraction"] is not None:
        return m["fraction"]
    if m["done"] is not None and m["total"]:
        return min(1.0, max(0.0, m["done"] / m["total"]))
    return None


def overall(st: dict) -> float | None:
    """Weighted mean over milestones; closed ones count as complete. None if nothing measurable."""
    ms = st["milestones"]
    if not ms:
        return None
    if len(ms) == 1 and fraction(ms[0]) is None:
        return None
    tot = sum(m["weight"] for m in ms)
    got = sum(m["weight"] * (1.0 if m["closed"] else (fraction(m) or 0.0)) for m in ms)
    return got / tot if tot else None


TIMES = "progress.times"  # written by the supervisor (_shim.ProgressClock): "SIZE TIME" lines


def _notes(text: str) -> list[tuple[int, float]]:
    """The supervisor's notes of when the progress file reached each size (the latest run of
    growing sizes: a smaller size means the file was replaced)."""
    out: list[tuple[int, float]] = []
    for line in text.splitlines():
        try:
            a, b = line.split()
            size, t = int(a), float(b)
        except ValueError:
            continue
        if out and size < out[-1][0]:
            out = []
        out.append((size, t))
    return out


def _arrival(notes: list, end: int, fallback: float | None) -> float | None:
    """When the line ending at byte *end* was written: the first note that covers it; past the last
    note, *fallback* (the file's modification time). No notes at all: unknown (None)."""
    import bisect

    if not notes:
        return None
    i = bisect.bisect_left(notes, (end, float("-inf")))
    return notes[i][1] if i < len(notes) else fallback


def _fold(st: dict, lines: list[bytes], base: int, notes: list, mtime: float) -> None:
    """Fold whole lines that start at byte *base* of the file; untimed ones get their arrival time."""
    end = base
    for raw in lines:
        end += len(raw) + 1
        ev = parse_line(raw.decode(errors="replace"))
        if ev is None:
            continue
        if not _num_ok(ev.get("t")):
            t = _arrival(notes, end, mtime)
            if t is not None:
                ev["t"] = t
        apply(st, ev, mtime)


class Reader:
    """Incremental reader: keeps the folded state and the offset per file, so following a growing
    file costs only its new bytes. Lines without a time of their own get the time the supervisor
    noted them arriving (progress.times beside the file; none for jobs it did not note)."""

    def __init__(self):
        self._cache: dict[str, tuple[int, int, bytes, dict]] = {}
        self._clock: dict[str, tuple[int, bytes, list]] = {}

    def _times(self, path: str, reset: bool) -> list:
        tp = os.path.join(os.path.dirname(path), TIMES)
        off, partial, notes = (0, b"", []) if reset else self._clock.get(path, (0, b"", []))
        try:
            with open(tp, "rb") as f:
                f.seek(off)
                data = f.read()
        except OSError:
            return notes
        if data:
            off += len(data)
            text = (partial + data).rsplit(b"\n", 1)
            partial = text[1] if len(text) > 1 else text[0]
            if len(text) > 1:
                new = _notes(text[0].decode(errors="replace"))
                if new and notes and new[0][0] < notes[-1][0]:
                    notes = []
                notes = notes + new
        self._clock[path] = (off, partial, notes)
        return notes

    def read(self, path: str, metric_specs: dict | None = None) -> dict | None:
        from .jobfiles import GZ, log_path

        real = log_path(path)
        if real.endswith(GZ):
            return self._read_packed(path, real, metric_specs)
        try:
            stt = os.stat(path)
        except OSError:
            self._cache.pop(path, None)
            return None
        ino, size = stt.st_ino, stt.st_size
        off, cino, partial, st = self._cache.get(path, (0, ino, b"", None))
        reset = st is None or cino != ino or size < off
        if reset:
            off, partial, st = 0, b"", new_state(metric_specs)
        if size > off:
            notes = self._times(path, reset)
            try:
                with open(path, "rb") as f:
                    f.seek(off)
                    data = f.read(size - off)
            except OSError:
                return st if st["lines"] else None
            base = off - len(partial)
            off += len(data)
            lines = (partial + data).split(b"\n")
            partial = lines.pop()
            _fold(st, lines, base, notes, stt.st_mtime)
            if not st["updated"]:
                st["updated"] = stt.st_mtime
        self._cache[path] = (off, ino, partial, st)
        return st if has_any(st) else None

    def _read_packed(self, path: str, real: str, metric_specs: dict | None) -> dict | None:
        """A packed (finished) job's reports: folded once, kept (under the plain path, as callers
        name it) while the packed file is the same."""
        import gzip

        try:
            stt = os.stat(real)
        except OSError:
            return None
        hit = self._cache.get(path)
        if hit and hit[1] == stt.st_ino and hit[0] == stt.st_size:
            st = hit[3]
        else:
            from .jobfiles import log_path, open_log

            st = new_state(metric_specs)
            try:
                with open_log(log_path(os.path.join(os.path.dirname(path), TIMES))) as f:
                    notes = _notes(f.read().decode(errors="replace"))
            except (OSError, EOFError):
                notes = []
            try:
                with gzip.open(real, "rb") as f:
                    data = f.read()
            except (OSError, EOFError):
                return None
            lines = data.split(b"\n")
            lines.pop()  # the end of the last line (a partial last line is left out, as when running)
            _fold(st, lines, 0, notes, stt.st_mtime)
            if not st["updated"]:
                st["updated"] = stt.st_mtime
            self._cache[path] = (stt.st_size, stt.st_ino, b"", st)
        return st if has_any(st) else None

    def forget_except(self, paths) -> None:
        keep = set(paths)
        for p in [p for p in self._cache if p not in keep]:
            del self._cache[p]
            self._clock.pop(p, None)


def has_any(st: dict) -> bool:
    """Whether the folded state has anything to show."""
    return bool(st["milestones"] or st.get("checks") or st.get("state") or st.get("cycles")
                or st.get("gauges") or st.get("beats") or st.get("metrics"))


_reader = Reader()


def for_job(store, job_id: int, reader: Reader | None = None) -> dict | None:
    """Progress of a job's latest attempt (tasks), or None if it reported none."""
    atts = store.attempts(job_id)
    if not atts:
        return None
    return (reader or _reader).read(os.path.join(store.attempt_dir(job_id, atts[-1]), FILE),
                                    _metric_specs(store, job_id))


_SPECS: dict = {}  # (store home, job id) -> the metric specs given at submit (a spec never changes)


def _metric_specs(store, job_id: int) -> dict:
    key = (store.home, job_id)
    if key not in _SPECS:
        try:
            _SPECS[key] = store.spec(job_id).get("metric_specs") or {}
        except Exception:  # noqa: BLE001 - no spec: no declared metrics
            _SPECS[key] = {}
        if len(_SPECS) > 4096:
            _SPECS.clear()
    return _SPECS[key]


# A straight line through the first moments of a run says little (start-up, caches, a first step
# that is not like the others): no estimate before this much is done and this long has passed.
ETA_MIN_FRACTION = 0.02
ETA_MIN_ELAPSED_S = 60.0


def eta(st: dict | None, frac: float | None, started: float | None, now: float) -> float | None:
    """Seconds left, linear in overall progress since the job started; None until the job is
    ETA_MIN_FRACTION done and has run ETA_MIN_ELAPSED_S."""
    if frac is None or not started or frac < ETA_MIN_FRACTION or frac >= 1.0:
        return None
    elapsed = now - started
    if elapsed < ETA_MIN_ELAPSED_S:
        return None
    return elapsed * (1 - frac) / frac


def eta_of(pg: dict | None, state: str | None, now: float) -> dict | None:
    """The estimate of time left for a running job ({"s", "lo", "hi", "how", "partial"}), from
    ``forecast``; None when it cannot be said or the job is not running."""
    from . import forecast
    from . import states as S

    if state not in S.LAUNCHED:
        return None
    return forecast.job(pg, now)


def eta_text(e: dict | None) -> str:
    """'eta 1h05m', 'eta 58m–1h12m', or 'eta ≥ 47m' when steps may come that were not declared (the
    estimate for the steps known so far)."""
    from . import forecast
    from .util import fmt_duration

    if not e:
        return ""
    if e.get("partial"):  # at least the estimate for the steps known so far
        return f"eta ≥ {fmt_duration(e['s'])}"
    return "eta " + forecast.text(e, fmt_duration)


def start_eta(store, job_id: int, now: float, reader: Reader | None = None) -> float | None:
    """Inherited ETA: seconds until a waiting job can start, from the jobs it waits on. Every one of
    them must have ended or be running with an ETA of its own (from its progress); the latest of
    those wins. None when that cannot be said (a dependency without progress, or itself waiting)."""
    from . import states as S

    deps = store.spec(job_id).get("deps") or []
    worst = None
    for d in deps:
        row = store.db.execute("SELECT state, started FROM jobs WHERE id=?", (d["job"],)).fetchone()
        if row is None:
            return None
        if row["state"] in S.TERMINAL:
            continue
        if row["state"] not in S.LAUNCHED:
            return None
        e = eta_of(summary(store, d["job"], row["state"], reader), row["state"], now)
        if e is None:
            return None
        worst = max(worst or 0.0, e["s"])
    return worst


# --------------------------------------------------------------------------- writing


def write_many(path: str | None, evs: list[dict]) -> bool:
    """Append several events in one write (each on its own line, all with the same time)."""
    from . import policy

    path = path or os.environ.get(ENV)
    if not path or not evs:
        return False
    policy.guard("writing progress")
    now = round(time.time(), 3)
    data = b"".join((json.dumps(dict({k: v for k, v in ev.items() if v is not None}, t=ev.get("t", now)),
                                separators=(",", ":")) + "\n").encode() for ev in evs)
    fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
    try:
        os.write(fd, data)
    finally:
        os.close(fd)
    return True


WATCH_FILE = "progress-watch.json"  # in the store: jobs whose progress some waiting job's condition reads


def notify(path: str | None) -> bool:
    """After writing something a condition may read (a state, a check): if a waiting job's
    condition reads this job's progress, start an admission tick now (detached) instead of letting
    it wait for the next scheduled look. The scheduler keeps the list of such jobs. Never raises."""
    try:
        path = os.path.abspath(path or os.environ.get(ENV) or "")
        adir = os.path.dirname(path)                     # <home>/jobs/<id>/attempts/<n>
        jdir = os.path.dirname(os.path.dirname(adir))    # <home>/jobs/<id>
        home = os.path.dirname(os.path.dirname(jdir))
        jid = int(os.path.basename(jdir))
        with open(os.path.join(home, WATCH_FILE)) as f:
            watched = json.load(f).get("jobs") or []
        if jid not in watched:
            return False
        stamp = os.path.join(adir, ".notified")  # at most one tick a second from one job's reports
        try:
            if time.time() - os.stat(stamp).st_mtime < 1.0:
                return False
        except FileNotFoundError:
            pass
        with open(stamp, "w"):
            pass
        os.utime(stamp)
        import subprocess

        from . import launch as L

        subprocess.Popen(L.tick_command(home), cwd="/", start_new_session=True, stdin=subprocess.DEVNULL,
                         stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, close_fds=True)
        return True
    except Exception:  # noqa: BLE001 - a missed fast path only means the next scheduled look sees it
        return False


def write(path: str | None, ev: dict) -> bool:
    """Append one event (adds "t"). No path (not running under nodus): does nothing.

    The one place progress is written (CLI, ``progress()``, ``steps()``, ``track()``): in read-only
    or progress-only mode it refuses (``policy.ReadOnlyError``) and writes nothing."""
    from . import policy

    path = path or os.environ.get(ENV)
    if not path:
        return False
    policy.guard("writing progress")
    ev = {k: v for k, v in ev.items() if v is not None}
    ev.setdefault("t", round(time.time(), 3))
    line = (json.dumps(ev, separators=(",", ":")) + "\n").encode()
    fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
    try:
        os.write(fd, line)  # one write: concurrent writers don't interleave within a line
    finally:
        os.close(fd)
    return True


# --------------------------------------------------------------------------- display

BAR_FULL, BAR_HALF_R, BAR_HALF_L = "━", "╸", "╺"
STYLE = {"running": "#3b8eea", "starting": "#3b8eea", "stopping": "yellow", "running_unsupervised": "#3b8eea",
         "succeeded": "#22c55e", "failed": "#ef4444", "timed_out": "#ef4444", "lost": "#ef4444",
         "failed_to_start": "#ef4444", "cancelled": "#eab308", "unknown": "magenta"}
TRACK = "grey27"


def bar_segments(frac: float | None, width: int, state: str = "running", now: float | None = None
                 ) -> list[tuple[str, str]]:
    """A progress bar as (text, style) segments, rich-style: a filled run with a half-cell end,
    on a dim track. frac None while running: a pulse moving along the track."""
    width = max(4, width)
    color = STYLE.get(state, "grey50")
    if frac is None:
        if state not in ("running", "starting", "running_unsupervised"):
            return [(BAR_FULL * width, TRACK)]
        span = max(3, width // 5)
        pos = int(((now or time.time()) * 3) % (width + span)) - span
        out = []
        for i in range(width):
            out.append((BAR_FULL, color if pos <= i < pos + span else TRACK))
        return _merge(out)
    halves = round(max(0.0, min(1.0, frac)) * width * 2)
    full, half = divmod(halves, 2)
    segs = [(BAR_FULL * full, color)]
    if half:
        segs.append((BAR_HALF_R, color))
    rest = width - full - half
    if rest > 0:
        segs.append(((BAR_HALF_L if not half and full else BAR_FULL) + BAR_FULL * (rest - 1), TRACK))
    return [s for s in segs if s[0]]


def _merge(segs):
    out: list[tuple[str, str]] = []
    for t, s in segs:
        if out and out[-1][1] == s:
            out[-1] = (out[-1][0] + t, s)
        else:
            out.append((t, s))
    return out


def ansi_bar(frac, width, state="running") -> str:
    """The same bar for a terminal (24-bit colour escapes)."""
    def esc(style):
        if style.startswith("#"):
            r, g, b = (int(style[i:i + 2], 16) for i in (1, 3, 5))
            return f"\033[38;2;{r};{g};{b}m"
        return {"grey27": "\033[38;5;238m", "yellow": "\033[33m", "magenta": "\033[35m"}.get(style, "\033[90m")
    return "".join(esc(s) + t for t, s in bar_segments(frac, width, state)) + "\033[0m"


def count_text(m: dict) -> str:
    if m["done"] is not None and m["total"]:
        return f"{_num(m['done'])}/{_num(m['total'])}"
    if m["done"] is not None:
        return _num(m["done"])
    return ""


def _num(x: float) -> str:
    return str(int(x)) if float(x).is_integer() else f"{x:g}"


# --------------------------------------------------------------------------- per job, for display

_EXCLUDED = ("skipped",)


def summary(store, job_id: int, state: str | None = None, reader: Reader | None = None) -> dict | None:
    """What to draw for a job: {"fraction", "milestones": [{name, fraction, count, current, closed,
    short, state}], "message"}. A task: its own milestones (None if it reported nothing). A flow:
    one milestone per task (finished tasks count as complete, skipped ones not at all).
    In progress-only mode messages (free text, which may carry results) are left out."""
    from . import policy

    pg = _summary(store, job_id, state, reader)
    if pg and policy.progress_only():
        pg["message"] = None
        for m in pg["milestones"]:
            m["message"] = None
        for c in pg.get("checks", []):
            c["message"] = None
        if pg.get("metrics"):  # values are results: only that a metric is reported, and how often
            from . import metrics as MT

            pg["metrics"] = {k: MT.hidden(m) for k, m in pg["metrics"].items()}
    return pg


def _summary(store, job_id: int, state: str | None, reader: Reader | None) -> dict | None:

    row = store.db.execute("SELECT kind, state, started FROM jobs WHERE id=?", (job_id,)).fetchone()
    if row is None:
        return None
    state = state or row["state"]
    if row["kind"] == "flow":
        ms, checks, updated = [], [], None
        for r in store.db.execute("SELECT id, key, state FROM jobs WHERE parent=? ORDER BY id", (job_id,)):
            if r["state"] in _EXCLUDED:
                continue
            sub = for_job(store, r["id"], reader)
            own = overall(sub) if sub else None
            f = 1.0 if r["state"] == "succeeded" else (own or 0.0)
            cur = next((m for m in sub["milestones"] if m["name"] == sub["current"]), None) if sub else None
            ms.append({"name": r["key"] or str(r["id"]), "fraction": f, "count": count_text(cur) if cur else "",
                       "done": cur["done"] if cur else None, "total": cur["total"] if cur else None,
                       "current": r["state"] in ("running", "starting", "stopping"), "closed": False,
                       "short": False, "state": r["state"], "message": cur["message"] if cur else None})
            checks += [dict(c, name=f"{r['key'] or r['id']}: {c['name']}") for c in (sub or {}).get("checks", [])]
            if sub and sub["updated"]:
                updated = max(updated or 0, sub["updated"])
        if not ms:
            return None
        return {"fraction": sum(m["fraction"] for m in ms) / len(ms), "milestones": ms, "message": None,
                "flow": True, "updated": updated, "checks": checks, "state": None, "cycles": None,
                "parallel": False, "max_running": {}, "otrace": [], "declared": False,
                "gauges": {}, "metrics": {}, "primary": "progress", "first_t": None, "last_t": None, "max_gap": None}
    st = for_job(store, job_id, reader)
    if st is None:
        return None
    pg = from_state(st, state)
    pg["started"] = row["started"]  # for the straight-line estimate of a job whose reports carry no times
    return pg


def from_state(st: dict, state: str | None) -> dict:
    """The summary of one task's folded progress (see ``summary``)."""
    from . import metrics as MT

    ms = []
    for m in st["milestones"]:
        f = fraction(m)
        ms.append({"name": m["name"], "fraction": 1.0 if m["closed"] and f is None else f,
                   "count": count_text(m), "done": m["done"], "total": m["total"],
                   "current": m["name"] == st["current"] and not m["closed"],
                   "closed": m["closed"], "short": m["closed"] and f is not None and f < 1.0,
                   "state": _ms_state(st, m, state), "message": m["message"],
                   "trace": list(m["trace"]), "ended": m["ended"], "weight": m["weight"],
                   "started": m["started"]})
        if st["parallel"]:
            ms[-1]["current"] = _active(m) and state in _LAUNCHED
    cur = next((m for m in st["milestones"] if m["name"] == st["current"]), None)
    frac = overall(st)
    if state == "succeeded":
        frac = 1.0
    return {"fraction": frac, "milestones": ms, "message": cur["message"] if cur else None, "flow": False,
            "updated": st["updated"], "checks": [dict(c) for c in st.get("checks", [])],
            "state": _copy_state(st["state"]), "cycles": dict(st["cycles"]) if st["cycles"] else None,
            "gauges": {k: dict(v) for k, v in st["gauges"].items()}, "primary": primary_of(st),
            "metrics": {k: MT.public(m) for k, m in st.get("metrics", {}).items()},
            "first_t": st["first_t"], "last_t": st["last_t"], "early_untimed": st["early_untimed"],
            "parallel": st["parallel"], "max_running": dict(st["max_running"]), "otrace": list(st["otrace"]),
            "declared": st["declared"],
            "max_gap": list(st["max_gap"]) if st["max_gap"] else None}


_LAUNCHED = ("starting", "running", "stopping")


def _ms_state(st: dict, m: dict, state: str | None) -> str:
    """A step's state: running while the job runs and it is under way, succeeded once complete or
    moved on from, else waiting (or, once the job ended, what the job ended as)."""
    if st["parallel"]:
        f = fraction(m)
        if m["closed"] or m["ended"] is not None or (f is not None and f >= 1.0):
            return "succeeded"
        return state if m["trace"] or m["started"] else "waiting"
    return state if m["name"] == st["current"] else ("succeeded" if m["closed"] else "waiting")


def _copy_state(s: dict | None) -> dict | None:
    if s is None:
        return None
    return dict(s, changes=[list(c) for c in s["changes"]], entered=list(s["entered"]))


def primary_of(st: dict) -> str | None:
    """What compact views show: the declared primary if the job reported it, else the first kind
    reported. 'progress' (milestones), 'state', 'cycles' or a gauge's name."""
    kinds = []
    for k in st.get("kinds", []):
        kinds.append(k.split(":", 1)[1] if k.startswith(("gauge:", "metric:")) else k)
    want = st.get("primary")
    if want in kinds:
        return want
    return kinds[0] if kinds else None


CHECK_MARK = {"passed": "✓", "failed": "✗", "skipped": "–"}


def checks_line(checks: list[dict]) -> str:
    """'3 passed, 1 failed' (other results by their own word)."""
    counts: dict[str, int] = {}
    for c in checks:
        counts[c["result"]] = counts.get(c["result"], 0) + 1
    order = ["passed", "failed", "skipped"]
    return ", ".join(f"{n} {r}" for r, n in sorted(counts.items(), key=lambda x: (order.index(x[0])
                                                                                 if x[0] in order else 3, x[0])))


# --------------------------------------------------------------------------- jobs without an end


def stall(pg: dict | None, stall_after: float | None, started: float | None, now: float,
          running: bool) -> dict | None:
    """The job is stalled now: running, and silent (no progress line of any kind) for longer than
    *stall_after* since its last line, or since it started if it never wrote one. Display only:
    it changes no outcome. {"since", "silent_s", "limit_s"} or None."""
    if not running or not stall_after:
        return None
    last = (pg or {}).get("last_t") or started
    if last is None:
        return None
    if now - last <= stall_after:
        return None
    return {"since": round(last + stall_after, 3), "silent_s": round(now - last, 1), "limit_s": stall_after}


def has_stalled(pg: dict | None, stall_after: float | None, started: float | None, ended: float | None,
                now: float) -> bool:
    """Whether the attempt has been stalled at any point: a silence longer than *stall_after*
    between its start and its first line, between two lines, or after its last line (until it
    ended, or now). Read from the file's times, so a stall that ended before anyone looked still
    counts. Lines written without a time count from when the file was read."""
    if not stall_after or started is None:
        return False
    pg = pg or {}
    gaps = []
    first, last = pg.get("first_t"), pg.get("last_t")
    if first is not None:
        if not pg.get("early_untimed"):
            gaps.append(first - started)
    elif last is None:  # never wrote a line
        gaps.append((ended or now) - started)
    if pg.get("max_gap"):
        gaps.append(pg["max_gap"][0])
    if last is not None:
        gaps.append((ended or now) - last)
    return any(g > stall_after for g in gaps)


def _int(n: float) -> str:
    return f"{int(n):,}"


def cycles_text(cy: dict, now: float | None = None) -> str:
    """'cycle 1,234 · 42s · 85/h': the count, the last cycle's duration, the recent rate."""
    from .util import fmt_duration

    parts = [f"cycle {_int(cy['count'])}"]
    if cy.get("last_s") is not None:
        parts.append(fmt_duration(cy["last_s"]))
    d = cy.get("durations") or []
    if d and sum(d) > 0:
        rate = len(d) / sum(d) * 3600
        parts.append(f"{rate:,.0f}/h" if rate >= 1 else f"{rate * 24:,.1f}/day")
    return " · ".join(parts)


def state_text(s: dict, now: float) -> str:
    """'fetching 12s': the state and the time spent in it."""
    from .util import fmt_duration

    if s.get("since") is None:
        return s["name"]
    return f"{s['name']} {fmt_duration(max(0.0, now - s['since']))}"


def gauge_text(name: str, g: dict) -> str:
    return f"{name} {_num(g['value'])}"


def primary_text(pg: dict, now: float, running: bool = True) -> str | None:
    """The compact text of the primary kind when it is not progress, else None."""
    p = pg.get("primary")
    if p in (None, "progress"):
        return None
    if p == "state" and pg.get("state"):
        return state_text(pg["state"], now) if running else pg["state"]["name"]
    if p == "cycles" and pg.get("cycles"):
        return cycles_text(pg["cycles"], now)
    if p in (pg.get("gauges") or {}):
        return gauge_text(p, pg["gauges"][p])
    if p in (pg.get("metrics") or {}):
        from . import metrics as MT

        return MT.text(p, pg["metrics"][p])
    return None


def best_text(pg: dict) -> str | None:
    """'best 0.081': the best of the first metric with a direction, shown beside a fraction (a search
    with a budget: trials 37/200 · best 0.081)."""
    from . import metrics as MT

    for m in (pg.get("metrics") or {}).values():
        if not m.get("hidden") and (m.get("spec") or {}).get("goal") and m.get("best") is not None:
            return f"best {MT.num(m['best'])}"
    return None


def empty_summary() -> dict:
    """The summary of a job that reported nothing yet (so a silent job can still show as stalled)."""
    return {"fraction": None, "milestones": [], "message": None, "flow": False, "updated": None, "checks": [],
            "state": None, "cycles": None, "gauges": {}, "metrics": {}, "primary": None, "first_t": None,
            "last_t": None, "early_untimed": False, "max_gap": None}


def stall_after_of(store, job_id: int) -> float | None:
    try:
        v = store.spec(job_id).get("stall_after")
    except Exception:  # noqa: BLE001 - no spec, no stall
        return None
    return float(v) if isinstance(v, (int, float)) and v > 0 else None


def job_json(store, job_id: int, state: str | None, started: float | None, now: float,
             reader: Reader | None = None, series: bool = True) -> dict | None:
    """The `progress` record of one job, stall included (a job that reported nothing at all can
    still be stalled)."""
    from . import states as S

    pg = summary(store, job_id, state, reader)
    sa = stall_after_of(store, job_id) if state in S.LAUNCHED else None
    if pg is None and stall(None, sa, started, now, True):
        pg = empty_summary()
    return as_json(pg, state, started, now, sa, series)


def as_json(pg: dict | None, state: str | None, started: float | None, now: float,
            stall_after: float | None = None, series: bool = True) -> dict | None:
    """The stable progress record of `show --json` and `ls --json` (None: the job reported none).
    *series*: include each metric's display series (``show``), or not (``ls``)."""
    from . import forecast
    from . import metrics as MT

    if pg is None:
        return None
    if started and not pg.get("started"):
        pg = dict(pg, started=started)
    cur = next((m for m in pg["milestones"] if m["current"]), None)
    frac = pg["fraction"]
    from . import states as S
    est = eta_of(pg, state, now)
    left = est["s"] if est else None
    per = forecast.steps(pg, now) if state in S.LAUNCHED and not pg.get("flow") else {}
    return {
        "fraction": None if frac is None else round(frac, 4),
        "phase": (cur["name"] or None) if cur else None,
        "done": cur["done"] if cur else None,
        "total": cur["total"] if cur else None,
        "message": (cur["message"] if cur else None) or pg.get("message"),
        "updated_at": pg.get("updated"),
        "eta_s": None if left is None else round(left),
        "eta_range_s": None if not est or est["hi"] is None else [round(est["lo"]), round(est["hi"])],
        "eta_basis": est["how"] if est else None,
        "eta_partial": bool(est and est.get("partial")),
        "parallel": bool(pg.get("parallel")),
        "milestones": [{"name": m["name"] or None, "done": m["done"], "total": m["total"],
                        "fraction": None if m["fraction"] is None else round(m["fraction"], 4),
                        "closed": m["closed"], "state": m["state"], "message": m["message"],
                        "started_at": m.get("started"), "ended_at": m.get("ended"),
                        "eta_s": round(per[m["name"]]["s"]) if m["name"] in per else None}
                       for m in pg["milestones"]],
        "checks": [{"name": c["name"], "result": c["result"], "at": c["t"], "message": c["message"]}
                   for c in pg.get("checks", [])],
        "primary": pg.get("primary"),
        "state": None if not pg.get("state") else {
            "name": pg["state"]["name"], "since": pg["state"]["since"], "changes": pg["state"]["count"],
            "recent": [{"at": t, "name": n} for t, n in pg["state"]["changes"]]},
        "cycles": None if not pg.get("cycles") else {
            "count": pg["cycles"]["count"], "last_at": pg["cycles"]["last_t"],
            "last_s": None if pg["cycles"]["last_s"] is None else round(pg["cycles"]["last_s"], 3),
            "per_hour": _rate(pg["cycles"])},
        "gauges": {k: {"value": g["value"], "at": g["t"], "min": g["min"], "max": g["max"]}
                   for k, g in (pg.get("gauges") or {}).items()},
        "metrics": {k: MT.as_json(m, series) for k, m in (pg.get("metrics") or {}).items()},
        "last_activity_at": pg.get("last_t"),
        "stalled": stall(pg, stall_after, started, now, state in S.LAUNCHED),
    }


def _rate(cy: dict) -> float | None:
    d = cy.get("durations") or []
    return round(len(d) / sum(d) * 3600, 3) if d and sum(d) > 0 else None
