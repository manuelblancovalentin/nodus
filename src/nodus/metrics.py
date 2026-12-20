"""Metrics: named numbers a job reports over time, with an optional direction, target and plateau
rule (issue #5). Folded by ``milestones`` from ``progress.jsonl``; nothing here writes anything.

A metric's spec::

    loss:min,target=0.05,plateau=0.1%/20,smooth=5

* ``min`` / ``max``: which way is better. Without it a metric is a named number with a history:
  no best, no trend, no plateau, no estimate.
* ``target=X``: the value that is good enough; shown with the distance to it and an estimate of
  when it will be reached.
* ``plateau=R/N``: on a plateau when the best value improved by less than R over the last N
  points; R relative (``0.1%``) or absolute (``0.001``).
* ``smooth=W``: the plateau rule and the trend use the median of the last W values instead of each
  value (default 1: none). A lucky low value from noise sets a best that the real curve takes a
  while to reach, and the best stays flat meanwhile, which looks like a plateau; a median of a
  few points damps such values. Use it for noisy metrics (a training loss), not for exact ones (an
  error count). Smoothing reduces early plateaus but cannot rule them out: when the noise left
  after it is comparable to R, a plateau can still be flagged early. Choose R well above it.

Every point updates the last value, the lowest and highest seen (exact, for ``metric(J, NAME) < X``),
the best (exact, by goal), a ring of the last N + 1 best values (smoothed, with their times) for the
plateau rule and the trend, and a display series of at most ``MAX_SERIES`` points: when full,
neighbours are merged into ``[t, low, high]``, so spikes survive and older points are coarser.
"""

from __future__ import annotations

import re
from collections import deque

MAX_METRICS = 32
MAX_SERIES = 512
MAX_WINDOW = 1000      # plateau N at most
MAX_SMOOTH = 101
TREND_POINTS = 20      # the trend's window when no plateau rule says otherwise
NAME_LEN = 80

_PLATEAU = re.compile(r"^\s*([0-9]*\.?[0-9]+(?:[eE][-+]?[0-9]+)?)\s*(%?)\s*/\s*([0-9]+)\s*$")


class SpecError(ValueError):
    pass


def parse_plateau(text) -> tuple[float, bool, int]:
    """'0.1%/20' -> (0.001, True, 20); '0.002/50' -> (0.002, False, 50)."""
    m = _PLATEAU.match(str(text))
    if not m:
        raise SpecError(f"a plateau rule is R/N, e.g. 0.1%/20 (relative) or 0.001/20 (absolute), not {text!r}")
    r, pct, n = float(m.group(1)), bool(m.group(2)), int(m.group(3))
    if not 2 <= n <= MAX_WINDOW:
        raise SpecError(f"a plateau rule's N (points) must be between 2 and {MAX_WINDOW}, not {n}")
    return (r / 100 if pct else r), pct, n


def check_spec(goal=None, target=None, plateau=None, smooth=None) -> dict:
    """A validated spec: {"goal", "target", "plateau": "R/N" | None, "smooth"}."""
    if goal is not None and goal not in ("min", "max"):
        raise SpecError(f"a metric's goal is min or max, not {goal!r}")
    if target is not None:
        if isinstance(target, bool) or not isinstance(target, (int, float)) or target != target:
            raise SpecError(f"a metric's target is a number, not {target!r}")
        if goal is None:
            raise SpecError("a target needs a direction: min or max")
        target = float(target)
    if plateau is not None:
        if goal is None:
            raise SpecError("a plateau rule needs a direction: min or max")
        parse_plateau(plateau)
        plateau = str(plateau).replace(" ", "")
    if smooth is None:
        smooth = 1
    if isinstance(smooth, bool) or not isinstance(smooth, int) or not 1 <= smooth <= MAX_SMOOTH:
        raise SpecError(f"smooth is a number of points between 1 and {MAX_SMOOTH}, not {smooth!r}")
    return {"goal": goal, "target": target, "plateau": plateau, "smooth": smooth}


def parse_spec(text: str) -> tuple[str, dict]:
    """'loss:min,target=0.05,plateau=0.1%/20,smooth=5' -> ('loss', spec)."""
    name, sep, rest = str(text).partition(":")
    name = name.strip()
    if not name or len(name) > NAME_LEN or any(c.isspace() for c in name):
        raise SpecError(f"a metric spec starts with the metric's name, as in loss:min,plateau=0.1%/20: {text!r}")
    kw: dict = {}
    for part in [p.strip() for p in rest.split(",") if p.strip()] if sep else []:
        if part in ("min", "max"):
            kw["goal"] = part
            continue
        key, eq, val = part.partition("=")
        if not eq or key not in ("target", "plateau", "smooth", "goal"):
            raise SpecError(f"unknown part {part!r} in metric spec {text!r}: use min|max, target=X, plateau=R/N, smooth=W")
        if key == "target":
            try:
                kw["target"] = float(val)
            except ValueError:
                raise SpecError(f"target is a number, not {val!r}") from None
        elif key == "smooth":
            try:
                kw["smooth"] = int(val)
            except ValueError:
                raise SpecError(f"smooth is a number of points, not {val!r}") from None
        else:
            kw[key] = val
    return name, check_spec(**kw)


def spec_text(name: str, spec: dict) -> str:
    parts = [p for p in (spec.get("goal"),) if p]
    if spec.get("target") is not None:
        parts.append(f"target={spec['target']:g}")
    if spec.get("plateau"):
        parts.append(f"plateau={spec['plateau']}")
    if (spec.get("smooth") or 1) > 1:
        parts.append(f"smooth={spec['smooth']}")
    return name + (":" + ",".join(parts) if parts else "")


def spec_from_event(ev: dict) -> dict | None:
    """The spec in a {"metric_spec": NAME, ...} line, or None if it is not a valid one."""
    try:
        return check_spec(ev.get("goal"), ev.get("target"), ev.get("plateau"), ev.get("smooth"))
    except SpecError:
        return None


# --------------------------------------------------------------------------- folding


def new(spec: dict | None = None, source: str | None = None) -> dict:
    m = {"n": 0, "last": None, "last_t": None, "low": None, "high": None, "best": None, "best_t": None,
         "spec": None, "spec_source": None, "plateau_since": None, "plateau_reached_at": None,
         "plateau_reached_n": None, "target_reached_at": None, "trend": None, "target_eta_s": None,
         "series": [], "_ring": deque(maxlen=TREND_POINTS + 1), "_raw": deque(maxlen=1), "_sbest": None}
    if spec:
        set_spec(m, spec, source)
    return m


def set_spec(m: dict, spec: dict, source: str | None) -> None:
    m["spec"], m["spec_source"] = dict(spec), source
    n = parse_plateau(spec["plateau"])[2] if spec.get("plateau") else TREND_POINTS
    m["_ring"] = deque(m["_ring"], maxlen=n + 1)
    m["_raw"] = deque(m["_raw"], maxlen=spec.get("smooth") or 1)


def _better(goal: str, a: float, b: float) -> bool:
    return a < b if goal == "min" else a > b


def _median(xs) -> float:
    s = sorted(xs)
    k = len(s) // 2
    return s[k] if len(s) % 2 else (s[k - 1] + s[k]) / 2


def point(m: dict, v: float, t: float | None) -> None:
    """Fold one value."""
    m["n"] += 1
    m["last"], m["last_t"] = v, t
    m["low"] = v if m["low"] is None else min(m["low"], v)
    m["high"] = v if m["high"] is None else max(m["high"], v)
    _series_add(m["series"], t, v)
    spec = m["spec"] or {}
    goal = spec.get("goal")
    if not goal:
        return
    if m["best"] is None or _better(goal, v, m["best"]):
        m["best"], m["best_t"] = v, t
    m["_raw"].append(v)
    s = v if m["_raw"].maxlen == 1 else _median(m["_raw"])
    if m["_sbest"] is None or _better(goal, s, m["_sbest"]):
        m["_sbest"] = s
    sbest = m["_sbest"]
    ring = m["_ring"]
    ring.append((t, sbest))
    target = spec.get("target")
    if target is not None and m["target_reached_at"] is None and not _better(goal, target, m["best"]):
        m["target_reached_at"] = t if t is not None else 0.0
    # the trend over the ring: improvement from its oldest best to now
    t0, b0 = ring[0]
    gain = (b0 - sbest) if goal == "min" else (sbest - b0)
    m["trend"] = None
    m["target_eta_s"] = None
    if len(ring) >= 3:
        dt = (t - t0) if t is not None and t0 is not None else None
        rate = gain / dt if dt else None
        m["trend"] = {"points": len(ring) - 1, "gain": gain, "relative": gain / abs(b0) if b0 else None,
                      "per_s": rate}
        if target is not None and m["target_reached_at"] is None and rate and rate > 0:
            m["target_eta_s"] = abs(sbest - target) / rate
    if spec.get("plateau") and len(ring) == ring.maxlen:
        r, rel, _n = parse_plateau(spec["plateau"])
        on = gain <= 0 or (gain / abs(b0) < r if rel and b0 else (not rel and gain < r))
        if on:
            if m["plateau_since"] is None:
                m["plateau_since"] = t if t is not None else 0.0
            if m["plateau_reached_at"] is None:
                m["plateau_reached_at"], m["plateau_reached_n"] = m["plateau_since"], m["n"]
        else:
            m["plateau_since"] = None


def _series_add(series: list, t, v) -> None:
    series.append([t, v, v])
    if len(series) > MAX_SERIES:
        merged = []
        for i in range(0, len(series) - 1, 2):
            a, b = series[i], series[i + 1]
            merged.append([b[0], min(a[1], b[1]), max(a[2], b[2])])
        if len(series) % 2:
            merged.append(series[-1])
        series[:] = merged


def public(m: dict) -> dict:
    """A copy without the folding internals."""
    out = {k: v for k, v in m.items() if not k.startswith("_")}
    out["series"] = [list(p) for p in m["series"]]
    out["spec"] = dict(m["spec"]) if m["spec"] else None
    out["trend"] = dict(m["trend"]) if m["trend"] else None
    return out


def hidden(m: dict) -> dict:
    """What --progress-only shows of a metric: that it is reported, and how many points. Values,
    best, trend, plateau and target are results."""
    return {"n": m["n"], "last_t": m["last_t"], "hidden": True}


def has_reached(m: dict | None, op: str, x: float) -> bool:
    """metric(J, NAME) OP X: whether any reported value has satisfied it."""
    if not m or m.get("low") is None:
        return False
    return {"<": m["low"] < x, "<=": m["low"] <= x, ">": m["high"] > x, ">=": m["high"] >= x}[op]


# --------------------------------------------------------------------------- display


def num(x) -> str:
    if x is None:
        return "-"
    x = float(x)
    if x.is_integer() and abs(x) < 1e15:
        return f"{int(x):,}" if abs(x) >= 10000 else str(int(x))
    return f"{x:.4g}"


def _hm(t) -> str:
    from datetime import datetime

    return datetime.fromtimestamp(t).strftime("%H:%M") if t else "?"


def text(name: str, m: dict) -> str:
    """'loss 0.0612 (best 0.0598) · improving 2.1%/10 · target 0.05 in ~35m', or with a plateau."""
    from .util import fmt_duration

    if m.get("hidden"):
        return f"{name}: reported, {m['n']:,} point{'s' if m['n'] != 1 else ''}"
    out = f"{name} {num(m['last'])}"
    spec = m.get("spec") or {}
    if spec.get("goal") and m["best"] is not None and m["best"] != m["last"]:
        out += f" (best {num(m['best'])})"
    target = spec.get("target")
    if m.get("plateau_since") is not None:
        above = target is not None and m.get("target_reached_at") is None
        out += f" · plateau{' above target' if above else ''} since {_hm(m['plateau_since'])}"
    elif m.get("trend") and m["trend"]["gain"] > 0:
        rel = m["trend"].get("relative")
        out += f" · improving {rel * 100:.2g}%/{m['trend']['points']}" if rel is not None else \
            f" · improving {num(m['trend']['gain'])}/{m['trend']['points']}"
    elif m.get("trend") and spec.get("goal"):
        out += " · flat"
    if target is not None:
        if m.get("target_reached_at") is not None:
            out += f" · target {num(target)} reached"
        elif m.get("target_eta_s"):
            out += f" · target {num(target)} in ~{fmt_duration(m['target_eta_s'])}"
        elif m.get("plateau_since") is None:
            out += f" · target {num(target)}, eta unknown"
    return out


SPARK = "▁▂▃▄▅▆▇█"


def sparkline(m: dict, width: int) -> str:
    """The display series as one line of block characters (the last *width* points)."""
    pts = m.get("series") or []
    pts = pts[-max(1, width):]
    if not pts:
        return ""
    lo = min(p[1] for p in pts)
    hi = max(p[2] for p in pts)
    span = hi - lo
    if not span:
        return SPARK[3] * len(pts)
    return "".join(SPARK[min(7, int((p[2] - lo) / span * 7.999))] for p in pts)


def as_json(m: dict, series: bool = True) -> dict:
    if m.get("hidden"):
        return {"n": m["n"], "last_at": m["last_t"], "hidden": True}
    spec = m.get("spec") or {}
    trend = m.get("trend")
    return {
        "last": m["last"], "last_at": m["last_t"], "best": m["best"], "best_at": m["best_t"], "n": m["n"],
        "low": m["low"], "high": m["high"], "goal": spec.get("goal"), "target": spec.get("target"),
        "plateau_rule": spec.get("plateau"), "smooth": spec.get("smooth") or 1, "spec_source": m.get("spec_source"),
        "plateau_since": m.get("plateau_since"), "plateau_reached_at": m.get("plateau_reached_at"),
        "target_reached_at": m.get("target_reached_at"),
        "target_eta_s": None if m.get("target_eta_s") is None else round(m["target_eta_s"]),
        "trend": None if not trend else {"points": trend["points"], "gain": trend["gain"],
                                         "relative": trend["relative"], "per_s": trend["per_s"]},
        **({"series": [list(p) for p in m["series"]]} if series else {}),
    }
