# A frozen copy of src/nodus/milestones.py as released in nodus 0.3.0 (git show v0.3.0:...), so tests
# can check that files written by newer versions still read correctly in 0.3.0. Do not edit.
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
import time

FILE = "progress.jsonl"
ENV = "NODUS_PROGRESS"


# --------------------------------------------------------------------------- reading


def new_state() -> dict:
    return {"milestones": [], "current": None, "updated": None, "lines": 0, "checks": []}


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
         "started": None, "updated": None, "message": None}
    st["milestones"].append(m)
    return m


def _has_data(m: dict) -> bool:
    return m["done"] is not None or m["fraction"] is not None or m["total"] is not None


def parse_line(line: str) -> dict | None:
    line = line.strip()
    if not line:
        return None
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


def apply(st: dict, ev: dict) -> None:
    """Fold one event into the state."""
    t = ev.get("t") if isinstance(ev.get("t"), (int, float)) else None
    st["lines"] += 1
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
    if isinstance(ev.get("steps"), list):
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
        for x in st["milestones"]:
            if x["name"] == cur:
                x["closed"] = True
        st["current"] = m["name"]
        m["closed"] = False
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


class Reader:
    """Incremental reader: keeps the folded state and the offset per file, so following a growing
    file costs only its new bytes."""

    def __init__(self):
        self._cache: dict[str, tuple[int, int, bytes, dict]] = {}

    def read(self, path: str) -> dict | None:
        try:
            stt = os.stat(path)
        except OSError:
            self._cache.pop(path, None)
            return None
        ino, size = stt.st_ino, stt.st_size
        off, cino, partial, st = self._cache.get(path, (0, ino, b"", None))
        if st is None or cino != ino or size < off:
            off, partial, st = 0, b"", new_state()
        if size > off:
            try:
                with open(path, "rb") as f:
                    f.seek(off)
                    data = f.read(size - off)
            except OSError:
                return st if st["lines"] else None
            off += len(data)
            lines = (partial + data).split(b"\n")
            partial = lines.pop()
            for raw in lines:
                ev = parse_line(raw.decode(errors="replace"))
                if ev is not None:
                    apply(st, ev)
            if not st["updated"]:
                st["updated"] = stt.st_mtime
        self._cache[path] = (off, ino, partial, st)
        return st if st["milestones"] or st.get("checks") else None

    def forget_except(self, paths) -> None:
        keep = set(paths)
        for p in [p for p in self._cache if p not in keep]:
            del self._cache[p]


_reader = Reader()


def for_job(store, job_id: int, reader: Reader | None = None) -> dict | None:
    """Progress of a job's latest attempt (tasks), or None if it reported none."""
    atts = store.attempts(job_id)
    if not atts:
        return None
    return (reader or _reader).read(os.path.join(store.attempt_dir(job_id, atts[-1]), FILE))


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
        pg = summary(store, d["job"], row["state"], reader)
        left = eta(None, pg["fraction"] if pg else None, row["started"], now)
        if left is None:
            return None
        worst = max(worst or 0.0, left)
    return worst


# --------------------------------------------------------------------------- writing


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
    return pg


def _summary(store, job_id: int, state: str | None, reader: Reader | None) -> dict | None:
    row = store.db.execute("SELECT kind, state FROM jobs WHERE id=?", (job_id,)).fetchone()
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
                "flow": True, "updated": updated, "checks": checks}
    st = for_job(store, job_id, reader)
    if st is None:
        return None
    ms = []
    for m in st["milestones"]:
        f = fraction(m)
        ms.append({"name": m["name"], "fraction": 1.0 if m["closed"] and f is None else f,
                   "count": count_text(m), "done": m["done"], "total": m["total"],
                   "current": m["name"] == st["current"] and not m["closed"],
                   "closed": m["closed"], "short": m["closed"] and f is not None and f < 1.0,
                   "state": state if m["name"] == st["current"] else ("succeeded" if m["closed"] else "waiting"),
                   "message": m["message"]})
    cur = next((m for m in st["milestones"] if m["name"] == st["current"]), None)
    frac = overall(st)
    if state == "succeeded":
        frac = 1.0
    return {"fraction": frac, "milestones": ms, "message": cur["message"] if cur else None, "flow": False,
            "updated": st["updated"], "checks": [dict(c) for c in st.get("checks", [])]}


CHECK_MARK = {"passed": "✓", "failed": "✗", "skipped": "–"}


def checks_line(checks: list[dict]) -> str:
    """'3 passed, 1 failed' (other results by their own word)."""
    counts: dict[str, int] = {}
    for c in checks:
        counts[c["result"]] = counts.get(c["result"], 0) + 1
    order = ["passed", "failed", "skipped"]
    return ", ".join(f"{n} {r}" for r, n in sorted(counts.items(), key=lambda x: (order.index(x[0])
                                                                                 if x[0] in order else 3, x[0])))


def as_json(pg: dict | None, state: str | None, started: float | None, now: float) -> dict | None:
    """The stable progress record of `show --json` and `ls --json` (None: the job reported none)."""
    if pg is None:
        return None
    cur = next((m for m in pg["milestones"] if m["current"]), None)
    frac = pg["fraction"]
    from . import states as S
    left = eta(None, frac, started, now) if state in S.LAUNCHED else None
    return {
        "fraction": None if frac is None else round(frac, 4),
        "phase": (cur["name"] or None) if cur else None,
        "done": cur["done"] if cur else None,
        "total": cur["total"] if cur else None,
        "message": (cur["message"] if cur else None) or pg.get("message"),
        "updated_at": pg.get("updated"),
        "eta_s": None if left is None else round(left),
        "milestones": [{"name": m["name"] or None, "done": m["done"], "total": m["total"],
                        "fraction": None if m["fraction"] is None else round(m["fraction"], 4),
                        "closed": m["closed"], "state": m["state"], "message": m["message"]}
                       for m in pg["milestones"]],
        "checks": [{"name": c["name"], "result": c["result"], "at": c["t"], "message": c["message"]}
                   for c in pg.get("checks", [])],
    }
