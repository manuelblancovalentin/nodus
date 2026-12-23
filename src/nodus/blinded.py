"""An allowlist view of a store for blinded projects: ``nodus blinded``.

It shows, for each job, only:
- an opaque id (random, assigned at creation);
- neutral liveness: ``not started``, ``alive`` or ``not alive``;
- timestamps;
- numeric progress counters;
- resource use.

It never shows names, commands, arguments, environments, paths, tags, states, exit codes,
evidence, progress messages or step names, logs or outcomes. ``not alive`` says nothing about how
a job ended.

It is built to be safe to run during a blinded experiment:

* **Allowlisted reads.** It reads only these files, directly, without the SQLite index:
  - ``jobs/<id>/public.json`` (opaque id, project, kind);
  - the attempt directory names;
  - ``attempts/<n>/shim.json`` (the process identity);
  - ``attempts/<n>/usage.json`` (numbers only: an observed job's samples, or a managed job's
    final accounting, written apart from the exit record from 0.2.0a4 on);
  - ``attempts/<n>/progress.jsonl``, keeping only numbers.

  Plus ``/proc`` for liveness and live usage. It never opens job output, environments, specs,
  launch or intent records, exit records, completion records or events.
* **No effects.** No refresh of the index, no admission tick, no launch, no progress write, no
  acknowledgement. It never creates a store, and writes nothing anywhere.
"""

from __future__ import annotations

import json
import os

from . import _shim as proc
from . import milestones as MS

FIELDS = ("id", "liveness", "registered_at", "attempt_started_at", "last_progress_at", "progress",
          "done", "total", "cycles", "cpu_s", "rss_bytes", "accounting")


def _json(path: str):
    try:
        with open(path) as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


def _progress(path: str) -> tuple[float | None, float | None, float | None, float | None, int | None]:
    """(overall fraction, done, total, time of the last record, cycles): numbers only. States,
    gauges and their names are never kept."""
    st, last_t = MS.new_state(), None
    try:
        with open(path, errors="replace") as f:
            for line in f:
                ev = MS.parse_line(line)
                if ev is None:
                    continue
                MS.apply(st, ev)
                if isinstance(ev.get("t"), (int, float)):
                    last_t = ev["t"]
    except OSError:
        return None, None, None, None, None
    frac = MS.overall(st)
    cur = next((m for m in st["milestones"] if m["name"] == st.get("current")), None) \
        or (st["milestones"][-1] if st["milestones"] else None)
    done = cur.get("done") if cur else None
    total = cur.get("total") if cur else None
    if last_t is None:
        try:
            last_t = os.stat(path).st_mtime
        except OSError:
            pass
    return frac, done, total, last_t, (st["cycles"] or {}).get("count")


def _live_usage(pid: int, start) -> tuple[float | None, int | None]:
    if not proc.is_alive(pid, start):
        return None, None
    r = proc._cpu_rss(pid)
    return (round(r[0], 3), r[1]) if r else (None, None)


def view(home: str, project: str | None = None) -> list[dict]:
    """One allowlisted row per job of *project* (or every project), in an order that does not
    follow job ids or names (by opaque id)."""
    from . import _platform

    _platform.require()
    jobs_dir = os.path.join(home, "jobs")
    try:
        names = os.listdir(jobs_dir)
    except FileNotFoundError:
        return []
    rows = []
    for name in names:
        if not name.isdigit():
            continue
        jdir = os.path.join(jobs_dir, name)
        pub = _json(os.path.join(jdir, "public.json"))
        if not pub or (project is not None and pub.get("project") != project) or pub.get("kind") == "flow":
            continue
        row = dict.fromkeys(FIELDS)
        row.update(id=pub["opaque"], registered_at=pub.get("created"), liveness="not started")
        if isinstance(pub.get("frozen"), dict):  # a packed job: its numbers were kept here
            row.update({k: v for k, v in pub["frozen"].items() if k in FIELDS and k not in ("id", "registered_at")})
            rows.append(row)
            continue
        row.update(attempt_fields(jdir, pub))
        rows.append(row)
    return sorted(rows, key=lambda r: r["id"])


def attempt_fields(jdir: str, pub: dict) -> dict:
    """The fields of a job's row that come from its latest attempt (numbers only)."""
    row: dict = {}
    try:
        atts = sorted(int(a) for a in os.listdir(os.path.join(jdir, "attempts")) if a.isdigit())
    except FileNotFoundError:
        atts = []
    if atts:
        adir = os.path.join(jdir, "attempts", str(atts[-1]))
        sh = _json(os.path.join(adir, "shim.json")) or {}
        j = sh.get("job") or {}
        alive = bool(j.get("pid")) and proc.is_alive(j["pid"], j.get("starttime"))
        row["liveness"] = "alive" if alive else "not alive"
        row["attempt_started_at"] = sh.get("started_at")
        if pub.get("observed"):
            us = _json(os.path.join(adir, "usage.json")) or {}
            row["cpu_s"], row["accounting"] = us.get("cpu_s"), us.get("accounting") or "unavailable"
            row["rss_bytes"] = us.get("rss_bytes") if alive else None
        elif alive:
            row["cpu_s"], row["rss_bytes"] = _live_usage(j["pid"], j.get("starttime"))
            row["accounting"] = "partial"
        else:  # ended: the supervisor's numbers-only final record (absent before 0.2.0a4)
            us = _json(os.path.join(adir, "usage.json")) or {}
            row["cpu_s"] = us.get("cpu_s")
            row["accounting"] = us.get("accounting") or ("unavailable" if not sh else
                                                         "unavailable (ended before nodus recorded usage apart)")
        frac, done, total, last, cycles = _progress(os.path.join(adir, "progress.jsonl"))
        row.update(progress=None if frac is None else round(frac, 4), done=done, total=total,
                   last_progress_at=last, cycles=cycles)
    return row


def render(rows: list[dict], now: float) -> str:
    from .util import fmt_duration

    if not rows:
        return "no jobs"
    head = f"{'ID':<13} {'LIVENESS':<12} {'PROGRESS':>8} {'COUNT':>13} {'SINCE':>8} {'LAST UPDATE':>11} {'CPU':>8} {'RSS':>8}"
    out = [head]
    for r in rows:
        pct = f"{r['progress'] * 100:.0f}%" if r["progress"] is not None else "-"
        cnt = f"{MS._num(r['done'])}/{MS._num(r['total'])}" if r["done"] is not None and r["total"] else \
            (f"{r['cycles']:,} cycles" if r.get("cycles") is not None else "-")
        since = fmt_duration(now - r["attempt_started_at"]) if r["attempt_started_at"] else "-"
        last = fmt_duration(now - r["last_progress_at"]) + " ago" if r["last_progress_at"] else "-"
        cpu = fmt_duration(r["cpu_s"]) if r["cpu_s"] is not None else "-"
        rss = f"{r['rss_bytes'] / 2**20:.0f}M" if r["rss_bytes"] else "-"
        out.append(f"{r['id']:<13} {r['liveness']:<12} {pct:>8} {cnt:>13} {since:>8} {last:>11} "
                   f"{cpu:>8} {rss:>8}")
    return "\n".join(out)
