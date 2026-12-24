"""How long a job, and each of its steps, has left: estimates from what was reported and when.

nodus has measured times: when every step reached every fraction. A straight line from the start
of the job to now ignores most of that: a job whose steps run fast early and slow late, or whose
steps run side by side, or that slowed down an hour ago, is mispredicted for hours. So:

- **A step like others that finished** (the same name with its digits aside: ``node-03`` at
  812/1342 and ``node-07``): the time those took from this fraction to their end. This
  captures a step's shape, fast or slow at the end, exactly. The range is what the finished ones
  took (all of them, up to the last 16).
- **Otherwise, its own recent rate**: the progress over the last quarter of its run (at least two
  minutes), divided by the time it took. When the step has been silent longer than one and a half
  of its usual gaps between reports, the silence counts too: it went slower than that. The range
  comes from the rates of the four parts of that window.
- **The whole job** fills its slots: steps run side by side as many at a time as were ever seen
  running at once (one for a job whose steps run in sequence). Running steps end when their
  estimates say; declared steps that have not started take the time their finished siblings took,
  or their weight at the job's recent overall rate. A job with no steps at all uses its own
  recent rate. Steps that were never declared cannot be foreseen.
- **No times at all** (lines without ``"t"`` from a job whose supervisor did not note when they
  arrived: one started by nodus 0.3.0 or older): the straight line from the job's start,
  ``elapsed × (1 − f) / f``, with ``how: "line"`` and no range.

Estimates come with a range (``lo``, ``hi``); views show it when it is wide enough to matter.
Nothing here is stored: it is computed from the folded progress (``milestones.summary``).
"""

from __future__ import annotations

import re
import statistics

MIN_FRACTION = 0.02     # no estimate before this much is done (of the job, or of a step on its own)
MIN_ELAPSED_S = 60.0    # ... nor before this long has passed
WINDOW_SHARE = 0.25     # the recent rate: over this share of the run so far
WINDOW_MIN_S = 120.0    # ... and at least this long
SIBLINGS = 16           # finished siblings that inform a step (the most recent ones)
SILENT_GAPS = 1.5       # silent longer than this many usual gaps: the silence counts
QUIET_GAPS = 10         # a step of a parallel job silent this many usual gaps (and QUIET_MIN_S)
QUIET_MIN_S = 300.0     # ... while others report has presumably ended without saying so


def family(m: dict) -> str:
    """Steps that are alike: the same name with its digits aside (``node-03``, ``node-17``). The
    totals may differ, or be unknown for a declared step that has not started: fractions compare."""
    return re.sub(r"\d+", "#", m.get("name") or "")


family_key = family


def finished(m: dict) -> bool:
    return m.get("ended") is not None and len(m.get("trace") or ()) >= 2


def running(m: dict) -> bool:
    f = m.get("fraction")
    return bool(m.get("trace")) and not m.get("closed") and m.get("ended") is None and (f is None or f < 1.0)


def quiet(m: dict, last_t: float | None) -> bool:
    """A running step of a parallel job that went silent long ago while the job kept reporting:
    it presumably ended without reporting its total (a step that is just slow reports anyway)."""
    tr = m.get("trace") or []
    if not tr or last_t is None:
        return False
    gaps = [b[0] - a[0] for a, b in zip(tr, tr[1:]) if b[0] > a[0]]
    gap = statistics.median(gaps) if gaps else 0.0
    return last_t - tr[-1][0] > max(QUIET_MIN_S, QUIET_GAPS * gap)


def _at(trace: list, f: float) -> float | None:
    """When a trace reached fraction *f* (interpolated between reports)."""
    prev = None
    for t, x in trace:
        if x >= f:
            if prev is None or x <= prev[1]:
                return t
            return prev[0] + (t - prev[0]) * (f - prev[1]) / (x - prev[1])
        prev = (t, x)
    return None


def _start(trace: list) -> float:
    """When a step really began: its first report, moved back along its first rate to fraction 0."""
    (t1, f1) = trace[0]
    if f1 <= 0 or len(trace) < 2:
        return t1
    t2, f2 = next(((t, f) for t, f in trace[1:] if f > f1), trace[-1])
    if f2 <= f1 or t2 <= t1:
        return t1
    return max(t1 - f1 * (t2 - t1) / (f2 - f1), t1 - (t2 - t1) * 10)


def duration(m: dict) -> float:
    return m["ended"] - _start(m["trace"])


def _pct(xs: list, q: float) -> float:
    xs = sorted(xs)
    i = q * (len(xs) - 1)
    lo, hi = int(i), min(int(i) + 1, len(xs) - 1)
    return xs[lo] + (xs[hi] - xs[lo]) * (i - lo)


def _est(s: float, lo: float | None, hi: float | None, how: str) -> dict:
    s = max(0.0, s)
    lo = s if lo is None else max(0.0, min(lo, s))
    hi = None if hi is None else max(hi, s)
    return {"s": s, "lo": lo, "hi": hi, "how": how}


def from_siblings(m: dict, sibs: list, now: float) -> dict | None:
    """Time left for running step *m*, from the finished steps like it."""
    if len(sibs) < 2 or not m.get("trace"):
        return None
    tl, f = m["trace"][-1]
    silent = max(0.0, now - tl)
    left = []
    for s in sibs[-SIBLINGS:]:
        ta = _at(s["trace"], f)
        if ta is not None:
            left.append(s["ended"] - ta - silent)
    if len(left) < 2:
        return None
    mid = statistics.median(left)
    if mid <= 0:  # slower than the ones before it: they say nothing more
        return None
    return _est(mid, min(left), max(left), "siblings")


def from_rate(trace: list, now: float, until: float = 1.0) -> dict | None:
    """Time left to reach *until* along *trace* [(t, fraction)], at its recent rate."""
    if len(trace) < 2:
        return None
    t0_all = trace[0][0]
    tl, fl = trace[-1]
    if fl >= until or now - t0_all < MIN_ELAPSED_S or fl < MIN_FRACTION:
        return None
    span = max(WINDOW_MIN_S, WINDOW_SHARE * (now - t0_all))
    start = max(t0_all, tl - span)
    win = [p for p in trace if p[0] >= start]
    before = [p for p in trace if p[0] < start]
    if before:  # the window starts between two reports: interpolate
        (ta, fa), (tb, fb) = before[-1], win[0] if win else trace[-1]
        f0 = fa + (fb - fa) * (start - ta) / (tb - ta) if tb > ta else fb
        win = [(start, f0)] + win
    t0, f0 = win[0]
    if tl <= t0 or fl <= f0:
        return None
    gaps = [b[0] - a[0] for a, b in zip(win, win[1:]) if b[0] > a[0]]
    gap = statistics.median(gaps) if gaps else 0.0
    silent = max(0.0, now - tl)
    if gap and silent > SILENT_GAPS * gap:  # overdue: progress since the last report is not there
        rate = (fl - f0) / (now - t0)
        left = (until - fl) / rate
    else:
        rate = (fl - f0) / (tl - t0)
        left = (until - fl) / rate - silent
    rates = []
    for k in range(4):
        a, b = t0 + (tl - t0) * k / 4, t0 + (tl - t0) * (k + 1) / 4
        fa, fb = _f_lin(win, a), _f_lin(win, b)
        rates.append((fb - fa) / (b - a) if b > a else 0.0)
    fast = max(rates)
    slow = min(rates)
    lo = (until - fl) / fast - silent if fast > 0 else None
    hi = (until - fl) / slow if slow > 0 else None
    if left <= 0:
        left = (until - fl) / ((fl - f0) / (now - t0))
    return _est(left, lo, hi, "rate")


def _f_lin(trace: list, t: float) -> float:
    """The fraction reached by time *t*, interpolated between the trace's points (which may be far
    apart: a long trace is thinned, and a gap is not a stop)."""
    prev = trace[0]
    if t <= prev[0]:
        return prev[1]
    for p in trace[1:]:
        if p[0] >= t:
            return prev[1] + (p[1] - prev[1]) * (t - prev[0]) / (p[0] - prev[0]) if p[0] > prev[0] else p[1]
        prev = p
    return prev[1]


def steps(pg: dict, now: float) -> dict:
    """{name: estimate} for every running step of a job."""
    ms = [m for m in pg.get("milestones") or () if m.get("trace") is not None]
    done: dict = {}
    for m in sorted((m for m in ms if finished(m)), key=lambda m: m["ended"]):
        done.setdefault(family(m), []).append(m)
    out = {}
    for m in ms:
        if not running(m) or (pg.get("parallel") and quiet(m, pg.get("last_t"))):
            continue
        e = from_siblings(m, done.get(family(m), []), now) or from_rate(m["trace"], now)
        if e:
            out[m["name"]] = e
    return out


def job(pg: dict | None, now: float) -> dict | None:
    """Time left for the whole job: {"s", "lo", "hi", "how"}, or None when it cannot be said."""
    if not pg or pg.get("flow"):
        return None
    return _job(pg, now) or line(pg, now)


def line(pg: dict, now: float) -> dict | None:
    """The straight line from the job's start (``pg["started"]``), for a job whose reports carry no
    times: nothing better is known."""
    f, started = pg.get("fraction"), pg.get("started")
    if pg.get("first_t") is not None or f is None or not started or f < MIN_FRACTION or f >= 1.0 \
            or now - started < MIN_ELAPSED_S:
        return None
    left = (now - started) * (1 - f) / f
    return {"s": left, "lo": left, "hi": None, "how": "line", "partial": not pg.get("declared")}


def _job(pg: dict, now: float) -> dict | None:
    f = pg.get("fraction")
    first = pg.get("first_t")
    if f is None or f >= 1.0 or f < MIN_FRACTION or first is None or now - first < MIN_ELAPSED_S:
        return None
    ms = [m for m in pg.get("milestones") or () if m.get("trace") is not None]
    overall = from_rate(pg.get("otrace") or [], now)
    if len(ms) <= 1:
        if ms and len(ms[0]["trace"]) >= 2:
            return from_rate(ms[0]["trace"], now) or overall
        return overall
    per = steps(pg, now)
    done: dict = {}
    for m in sorted((m for m in ms if finished(m)), key=lambda m: m["ended"]):
        done.setdefault(family(m), []).append(m)
    tot_w = sum(m.get("weight", 1.0) for m in ms) or 1.0
    # the job's recent overall rate, per unit of weight: for steps nothing else informs
    orate = None
    ot = pg.get("otrace") or []
    if overall and overall["s"] > 0 and ot:
        orate = (1.0 - ot[-1][1]) / overall["s"] * tot_w  # weight units per second
    par = bool(pg.get("parallel"))
    lanes: dict = {}  # family (or one lane for a job whose steps run in sequence) -> (running, waiting)
    for m in ms:
        if finished(m) or m.get("closed"):
            continue
        if par and running(m) and quiet(m, pg.get("last_t")):
            continue
        w = m.get("weight", 1.0)
        run_left, wait_dur = lanes.setdefault(family_key(m) if par else "", ([], []))
        if running(m):
            e = per.get(m["name"])
            if e is None:
                if not orate:
                    return overall
                left = (1 - (m.get("fraction") or 0.0)) * w / orate
                e = {"s": left, "lo": left, "hi": left}
            run_left.append(e)
        else:
            sib = done.get(family(m), [])
            ahead = [now - _start(x["trace"]) + per[x["name"]]["s"] for x in ms
                     if family(x) == family(m) and running(x) and x["name"] in per]
            if len(sib) >= 2:
                ds = [duration(s) for s in sib[-SIBLINGS:]]
                wait_dur.append({"s": statistics.median(ds), "lo": min(ds), "hi": max(ds)})
            elif ahead:  # none finished yet: as long as the running ones are expected to take
                d = statistics.median(ahead)
                wait_dur.append({"s": d, "lo": min(ahead), "hi": None})
            elif orate:
                d = w / orate
                wait_dur.append({"s": d, "lo": d, "hi": d})
            else:
                return overall
    if not lanes:
        return overall
    seen = pg.get("max_running") or {}

    def fill(key):
        end = 0.0
        for fam, (run_left, wait_dur) in lanes.items():
            cap = max(1, len(run_left), seen.get(fam, 1)) if par else 1
            slots = sorted([e[key] for e in run_left] + [0.0] * max(0, cap - len(run_left)))
            for d in wait_dur:
                slots[0] += d[key]
                slots.sort()
            end = max(end, max(slots))
        return end

    every = [e for r, w in lanes.values() for e in r + w]
    s = fill("s")
    lo = fill("lo")
    hi = None if any(e["hi"] is None for e in every) else fill("hi")
    how = "siblings" if any(e.get("how") == "siblings" for e in every) or any(done.values()) else "rate"
    out = _est(s, lo, hi, how)
    out["partial"] = not pg.get("declared")  # steps not declared up front cannot be foreseen
    return out


def text(e: dict | None, fmt) -> str:
    """'1h05m' or, when the range is wide enough to show, '58m–1h12m'."""
    if not e:
        return ""
    lo, hi = fmt(e["lo"]), fmt(e["hi"]) if e.get("hi") is not None else None
    if hi is None:
        return fmt(e["s"])
    if lo == hi or (e["hi"] - e["lo"]) < max(5.0, 0.1 * e["s"]):
        return fmt(e["s"])
    return f"{lo}–{hi}"
