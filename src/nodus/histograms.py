"""Distributions of finished jobs, per group: how long they ran, how much CPU and memory they took,
how busy they kept their CPUs, how long they waited, and how they ended.

Only the index is read. Each job counts once, by its latest attempt; jobs that never started have
no run time, CPU or memory and are left out of those metrics (they still count in ``outcome``).
"""

from __future__ import annotations

import math
import time

from . import states as S

METRICS = {
    # name: (SQL expression, unit, log-scaled bins, description)
    "wall": ("jobs.wall_s", "s", True, "run time (latest attempt)"),
    "cpu": ("jobs.cpu_s", "s", True, "CPU time (latest attempt)"),
    "mem": ("jobs.maxrss_kb * 1024.0", "B", True, "peak memory"),
    "eff": ("jobs.cpu_s / NULLIF(jobs.wall_s, 0)", "cores", False, "CPU efficiency: CPU time / run time, in cores"),
    "wait": ("jobs.started - jobs.created", "s", True, "queue wait: submitted to started"),
    "outcome": (None, "", False, "how jobs ended"),
}
GROUPS = {"project": "jobs.project", "name": "jobs.name", "state": "jobs.state",
          "day": "date(jobs.created, 'unixepoch', 'localtime')", "tag": "t.value", "all": "'all'"}


def collect(store, metric: str, by: str = "project", project: str | None = None,
            since: float | None = None) -> dict[str, list]:
    """{group: [values]} for finished tasks; for 'outcome', {group: [states]}."""
    if metric not in METRICS:
        raise ValueError(f"unknown metric {metric!r}: one of {', '.join(METRICS)}")
    if by not in GROUPS:
        raise ValueError(f"cannot group by {by!r}: one of {', '.join(GROUPS)}")
    expr = METRICS[metric][0] or "jobs.state"
    terminal = tuple(S.TERMINAL)
    where = f"jobs.kind='task' AND jobs.state IN ({','.join('?' * len(terminal))})"
    params: list = list(terminal)
    if metric != "outcome":
        where += f" AND jobs.started IS NOT NULL AND ({expr}) IS NOT NULL"
    if project:
        where += " AND jobs.project=?"
        params.append(project.removeprefix("@"))
    if since is not None:
        where += " AND jobs.created >= ?"
        params.append(since)
    src = "jobs, json_each(jobs.tags) t" if by == "tag" else "jobs"
    out: dict[str, list] = {}
    for r in store.db.execute(f"SELECT {GROUPS[by]} AS g, {expr} AS v FROM {src} WHERE {where} ORDER BY g", params):
        out.setdefault(str(r["g"]), []).append(r["v"])
    return out


def quantile(vals: list[float], q: float) -> float:
    s = sorted(vals)
    if not s:
        return math.nan
    i = (len(s) - 1) * q
    lo, hi = math.floor(i), math.ceil(i)
    return s[lo] + (s[hi] - s[lo]) * (i - lo)


def edges(vals: list[float], log: bool, n: int = 8) -> list[float]:
    """Bin edges shared by every group: log-spaced over positive values for durations and sizes
    (they span orders of magnitude), linear otherwise."""
    pos = [v for v in vals if v > 0] if log else vals
    if not pos:
        return [0.0, 1.0]
    lo, hi = min(pos), max(pos)
    if hi <= lo:
        return [lo, lo * 1.0001 + 1e-9]
    if log:
        a, b = math.log10(lo), math.log10(hi)
        return [10 ** (a + (b - a) * i / n) for i in range(n + 1)]
    return [lo + (hi - lo) * i / n for i in range(n + 1)]


def counts(vals: list[float], e: list[float]) -> list[int]:
    out = [0] * (len(e) - 1)
    for v in vals:
        for i in range(len(out)):
            if v <= e[i + 1] or i == len(out) - 1:
                if v >= e[0] or i == 0:
                    out[i] += 1
                break
    return out


def fmt(v: float, unit: str) -> str:
    if unit == "s":
        from .util import fmt_duration

        if v >= 1:
            return fmt_duration(v)
        ms = v * 1000
        return f"{ms:.0f}ms" if ms >= 10 else f"{ms:.1f}ms" if ms >= 1 else f"{ms:.2f}ms"
    if unit == "B":
        for u in ("B", "K", "M", "G", "T"):
            if v < 1024 or u == "T":
                return f"{v:.3g}{u}"
            v /= 1024
    return f"{v:.2g}"


def report(store, metric: str, by: str = "project", project: str | None = None, since: float | None = None,
           bins: int = 8) -> dict:
    """Everything the CLI and the panel draw, as plain data (what --json prints)."""
    data = collect(store, metric, by, project, since)
    _, unit, log, desc = METRICS[metric]
    rep: dict = {"metric": metric, "description": desc, "unit": unit, "by": by, "groups": []}
    if metric == "outcome":
        for g, states in data.items():
            ok = sum(1 for s in states if s == S.SUCCEEDED)
            stopped = sum(1 for s in states if s in (S.CANCELLED, S.SKIPPED))
            rep["groups"].append({"group": g, "n": len(states), "succeeded": ok, "stopped": stopped,
                                  "failed": len(states) - ok - stopped,
                                  "success_rate": ok / (len(states) - stopped) if len(states) > stopped else None})
        return rep
    allv = [v for vs in data.values() for v in vs]
    e = edges(allv, log, bins)
    rep["edges"] = e
    for g, vs in data.items():
        rep["groups"].append({"group": g, "n": len(vs), "median": quantile(vs, 0.5), "p90": quantile(vs, 0.9),
                              "max": max(vs), "counts": counts(vs, e)})
    return rep


BAR = 30


def render(rep: dict, color: bool = False) -> str:
    """Text histograms, one block per group, bins on rows."""
    lines = [f"{rep['description']}, by {rep['by']}"]
    if not rep["groups"]:
        return lines[0] + ("\n  no finished jobs with a tag" if rep["by"] == "tag" else "\n  no finished jobs")
    if rep["metric"] == "outcome":
        width = max(len(g["group"]) for g in rep["groups"])
        for g in rep["groups"]:
            n = g["n"] or 1
            ok, bad, stop = (round(BAR * g[k] / n) for k in ("succeeded", "failed", "stopped"))
            bar = "█" * ok + "▓" * bad + "░" * stop
            if color:
                bar = f"\033[32m{'█' * ok}\033[31m{'█' * bad}\033[2m{'░' * stop}\033[0m"
            rate = "-" if g["success_rate"] is None else f"{100 * g['success_rate']:.0f}%"
            lines.append(f"  {g['group']:<{width}}  {bar}{' ' * (BAR - ok - bad - stop)}  {rate:>4} ok  "
                         f"({g['succeeded']} ok, {g['failed']} failed, {g['stopped']} cancelled/skipped)")
        if not color:
            lines.append("  █ succeeded  ▓ failed  ░ cancelled or skipped")
        return "\n".join(lines)
    e, unit = rep["edges"], rep["unit"]
    labels = [f"{fmt(e[i], unit)}–{fmt(e[i + 1], unit)}" for i in range(len(e) - 1)]
    lw = max(len(x) for x in labels)
    for g in rep["groups"]:
        lines.append(f"\n  {g['group']}  ({g['n']} jobs; median {fmt(g['median'], unit)}, "
                     f"p90 {fmt(g['p90'], unit)}, max {fmt(g['max'], unit)})")
        top = max(g["counts"]) or 1
        for lab, c in zip(labels, g["counts"]):
            bar = "█" * round(BAR * c / top) if c else ""
            if c and not bar:
                bar = "▏"
            lines.append(f"    {lab:>{lw}}  {bar:<{BAR}}  {c or ''}")
    return "\n".join(lines)


def since_seconds(text: str | None) -> float | None:
    if not text:
        return None
    from .util import parse_duration

    return time.time() - parse_duration(text)
