"""Daemonless admission: the *tick*.

A tick re-evaluates every job that can still change, then launches waiting jobs whose
condition became true and rules out those whose condition became false, repeating until
nothing changes (so failures propagate down a whole chain in one tick). Ticks are serialized
by the store lock, so concurrent ticks never admit the same job twice.

Ticks are triggered by: every submit; the supervisor when a job starts and when it ends; a
scheduled one-shot for time conditions (``after(...)``); and opportunistically by every
``nodus`` command that reads state.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time

from . import conditions as C
from . import launch as L
from . import pools as SL
from . import registry as R
from . import windows as W
from . import states as S
from .util import fmt_duration


def _lookup(store):
    cache: dict[int, tuple[str, bool]] = {}

    def lookup(jid: int):
        if jid not in cache:
            r = store.db.execute("SELECT state, attempts FROM jobs WHERE id=?", (jid,)).fetchone()
            cache[jid] = (r["state"], r["attempts"] > 0) if r else (S.LOST, False)
        return cache[jid]

    lookup.check = lambda jid, name: check_of(store, jid, name)
    lookup.progress = lambda jid, atom: progress_of(store, jid, atom)
    return lookup, cache


def progress_of(store, jid: int, atom, now: float | None = None) -> bool:
    """Whether state(), stalled(), plateau() or metric() has happened in the job's latest attempt."""
    from . import metrics as MT

    func, name = atom.func, atom.name
    from . import milestones as MS

    try:
        pg = MS.summary(store, jid)
    except Exception:  # noqa: BLE001 - an unreadable progress file is no evidence
        pg = None
    if func == "state":
        return bool(pg and pg.get("state") and name in pg["state"]["entered"])
    if func in ("plateau", "metric"):
        m = (pg or {}).get("metrics", {}).get(name)
        if not m or m.get("hidden"):  # --progress-only hides values; ask the raw summary
            m = (_raw_metric(store, jid, name) if m else None)
        if func == "plateau":
            return bool(m and m.get("plateau_reached_at") is not None)
        return MT.has_reached(m, atom.op, atom.value)
    if func == "stalled":
        r = store.db.execute("SELECT state, started, ended FROM jobs WHERE id=?", (jid,)).fetchone()
        if r is None or r["started"] is None:
            return False
        ended = r["ended"] if r["state"] in S.TERMINAL else None
        if r["state"] in S.TERMINAL and ended is None:
            ended = r["started"]  # no recorded end: no silence can be claimed after its last line
        return MS.has_stalled(pg, MS.stall_after_of(store, jid), r["started"], ended,
                              time.time() if now is None else now)
    return False


def _raw_metric(store, jid: int, name: str) -> dict | None:
    """A metric with its values even under --progress-only (deciding is not showing)."""
    from . import metrics as MT
    from . import milestones as MS

    st = MS.for_job(store, jid)
    m = (st or {}).get("metrics", {}).get(name)
    return MT.public(m) if m else None


def check_of(store, jid: int, name: str) -> str | None:
    """The latest result of job *jid*'s named check (passed, failed, skipped), or None."""
    from . import milestones as MS

    try:
        pg = MS.summary(store, jid)
    except Exception:  # noqa: BLE001 - an unreadable progress file is no evidence
        return None
    for c in (pg or {}).get("checks", []):
        if c.get("name") == name:
            return c.get("result")
    return None


def _flow_room(store, flow_id: int, cache: dict) -> list:
    """[limit, running] for a flow's max_parallel (limit None = unlimited)."""
    if flow_id not in cache:
        limit = store.spec(flow_id).get("max_parallel")
        used = 0
        if limit:
            q = "SELECT COUNT(*) FROM jobs WHERE parent=? AND state IN (%s)" % ",".join("?" * len(S.LAUNCHED))
            used = store.db.execute(q, (flow_id, *S.LAUNCHED)).fetchone()[0]
        cache[flow_id] = [limit, used]
    return cache[flow_id]


def refresh_or_tick(store) -> None:
    """What inspection commands do first: an admission pass, or in read-only mode only a status
    refresh (which launches, rules out and stops nothing)."""
    from . import policy

    if policy.read_only():
        with store.lock():
            store.refresh_active()
    else:
        tick(store)


def tick(store, max_rounds: int = 1000) -> dict:
    """Admission. Each round: rule out jobs whose condition became false; collect the ready ones
    (condition true); admit them by priority then id while their flow and slot pools have room.
    Repeat until nothing changes, so failures propagate down a whole chain in one tick."""
    from . import policy

    policy.guard("an admission pass (tick)")
    launched, ruled_out = [], []
    watched: set[int] = set()
    with store.lock():
        store.refresh_active()
        lim = SL.limits(store)
        res = R.load(store)
        now = time.time()
        if res:
            _enforce_windows(store, res, now)
        for _ in range(max_rounds):
            changed = False
            lookup, state_cache = _lookup(store)
            rows = store.db.execute(
                "SELECT id, parent, project, priority, slots FROM jobs WHERE kind='task' AND state=?",
                (S.WAITING,)).fetchall()  # new jobs, and finished ones with a rerun requested
            ready = []
            why_now: dict = {}  # job -> (condition, clocks), to record which part let it start
            for r in rows:
                jid = r["id"]
                spec = store.spec(jid)
                if spec.get("observed"):  # never run by nodus: `nodus adopt` starts its watchers
                    continue
                newer = _newer_format(spec)
                if newer:  # neither start it nor rule it out: it may carry rules this version does not know
                    store.set_queue(jid, newer)
                    continue
                cond = spec.get("when")
                if cond:
                    req = store.pending_rerun(jid)
                    if req is not None and req.get("ignore_condition"):
                        cond = None  # rerun explicitly without its condition (recorded in the request)
                node = C.parse(cond) if cond else None
                clock = C.Clock.from_events(store.events(jid), record=True) if node and C.delays(node) else None
                verdict = True if not cond else C.evaluate(node, lookup, clock=clock)
                if clock is not None:
                    _keep_clocks(store, jid, clock)
                if verdict is None:
                    store.set_queue(jid, None)
                    if C.file_atoms(node):  # a file can appear without any nodus event: look again
                        ensure_tick_within(store, C.EXISTS_EVERY)
                    if node is not None:
                        _watch_progress(store, node, watched, now)
                elif verdict is False:
                    kind = "dependency_failed" if C.blames_failure(node, lookup) else "skipped"
                    why = "condition can no longer be met: " + C.explain(node, lookup, label=store.label)
                    store.add_event(jid, kind, reason=why)
                    ruled_out.append(jid)
                    store.refresh(jid, spec)
                    state_cache.pop(jid, None)
                    changed = True
                else:
                    ready.append((r, spec))
                    if node is not None:
                        why_now[jid] = (node, clock)
            ready.sort(key=lambda x: (-x[0]["priority"], x[0]["id"]))
            used = SL.usage(store) if lim else {}
            if res and any(sp.get("needs") for _, sp in ready):
                rused, held = R.usage(store)
            else:
                rused, held = {}, {}
            blocked: set[str] = set()  # pools ("pool:x") and resources ("res:x") a higher-priority job waits on
            room: dict = {}
            for r, spec in ready:
                jid, need = r["id"], r["slots"]
                if r["parent"] is not None:
                    limit, running = _flow_room(store, r["parent"], room)
                    if limit and running >= limit:
                        store.set_queue(jid, f"flow is at its max_parallel ({running}/{limit} running)")
                        continue
                needs = spec.get("needs") or {}
                why = _cannot_ever(store, r, spec, need, lim, needs, res, now)
                if why:  # never fits right now, whatever runs: wait without holding anyone up
                    store.set_queue(jid, why)
                    continue
                reasons, full = [], []
                for p in (SL.pools(r["project"], lim) if need else []):
                    if f"pool:{p}" in blocked or used.get(p, 0) + need > lim[p]:
                        full.append(f"pool:{p}")
                        reasons.append(f"{need} slot{'s' if need != 1 else ''} in the {SL.pool_label(p)} pool "
                                       f"({used.get(p, 0)}/{lim[p]} in use)")
                for name, k in needs.items():
                    cap = res[name]["capacity"]
                    if f"res:{name}" in blocked or rused.get(name, 0) + k > cap:
                        full.append(f"res:{name}")
                        reasons.append(f"{name}={k} ({rused.get(name, 0)}/{cap} in use)")
                if full:
                    blocked.update(full)
                    # it would fit, but a higher-priority job is already waiting on the same pool/resource
                    behind = not any(
                        (x.startswith("pool:") and used.get(x[5:], 0) + need > lim[x[5:]]) or
                        (x.startswith("res:") and rused.get(x[4:], 0) + needs[x[4:]] > res[x[4:]]["capacity"])
                        for x in full)
                    store.set_queue(jid, "waiting for " + " and ".join(reasons)
                                    + (", behind higher-priority jobs" if behind else ""))
                    continue
                alloc = R.allocate(res, needs, held) if needs else None
                if jid in why_now:
                    node, clock = why_now[jid]
                    extra = {"late_s": {k: round(v, 1) for k, v in clock.elapsed.items()}} if clock and clock.elapsed else {}
                    store.add_event(jid, "condition_met", condition=C.explain(node, lookup, label=store.label, clock=clock),
                                    **extra)
                L.launch(store, jid, spec, alloc=alloc)
                launched.append(jid)
                for p in (SL.pools(r["project"], lim) if need else []):
                    used[p] = used.get(p, 0) + need
                for name, k in needs.items():
                    rused[name] = rused.get(name, 0) + k
                    held.setdefault(name, set()).update(alloc[0][name]["devices"])
                    ws = W.parse_all(res[name].get("windows"))
                    if ws:  # make sure we look again when its window closes
                        _, closes = W.state(ws, now)
                        if closes:
                            schedule_tick(store, closes)
                if r["parent"] is not None:
                    room[r["parent"]][1] += 1
                store.set_queue(jid, None)
                store.refresh(jid, spec)
                state_cache.pop(jid, None)
                changed = True
            if not changed:
                break
            store.refresh_active()  # flows and anything that moved meanwhile
        _cleanup_flow_envs(store)
        _write_watch(store, watched)
        try:
            from . import archiving

            archiving.apply(store)  # at most once an hour; a cheap file read otherwise
        except Exception:  # noqa: BLE001 - tidying never blocks admission
            pass
    return {"launched": launched, "ruled_out": ruled_out}


def _watch_progress(store, node, watched: set, now: float) -> None:
    """A job left waiting on what other jobs report: look again soon (a job may append to its
    progress file without running nodus), and at the moment a silence would become a stall."""
    from . import milestones as MS

    polled = False
    for a in C.progress_atoms(node):
        jid = int(a.ref)
        r = store.db.execute("SELECT state, started FROM jobs WHERE id=?", (jid,)).fetchone()
        if r is None or r["state"] not in S.LAUNCHED:
            continue  # not running: nothing to report yet (its start ticks), or it never will
        if a.func != "stalled":
            watched.add(jid)  # `nodus progress` / nodus.state() then tick at once
            if not polled:
                ensure_tick_within(store, C.PROGRESS_EVERY)
                polled = True
            continue
        sa = MS.stall_after_of(store, jid)
        if not sa or r["started"] is None:
            continue
        try:
            pg = MS.summary(store, jid)
        except Exception:  # noqa: BLE001
            pg = None
        last = max(x for x in ((pg or {}).get("last_t"), r["started"]) if x is not None)
        due = last + sa + 1
        if due > now:
            schedule_tick(store, due)


def _write_watch(store, watched: set) -> None:
    """The jobs whose reports a waiting job reads (for the writers' fast path), if it changed."""
    from . import milestones as MS
    from ._shim import write_json_atomic
    from .util import read_json

    path = os.path.join(store.home, MS.WATCH_FILE)
    old = read_json(path)
    new = sorted(watched)
    if (old or {}).get("jobs", []) == new and (old is not None or not new):
        return
    write_json_atomic(path, {"jobs": new})


def _keep_clocks(store, jid: int, clock) -> None:
    """Persist the delays' clocks that started or stopped, and wake up when each started one ends:
    a restart continues the countdown instead of starting it again."""
    for kind, key, at, deadline in clock.changes:
        if kind == "started":
            store.add_event(jid, "delay_started", key=key, at=at, deadline=deadline)
            schedule_tick(store, deadline)
        else:
            store.add_event(jid, "delay_reset", key=key, at=at)
    clock.changes.clear()


def _newer_format(spec: dict) -> str | None:
    """Why this version must leave a job alone, if a newer nodus wrote it.

    Every job records the store schema of the nodus that submitted it. A release whose jobs carry
    anything an older admission pass would mishandle (a new constraint, condition or field it
    would ignore) raises the schema. Supervisors and commands of older versions sharing the store
    then leave such jobs waiting, for a version that understands them, instead of starting them
    without those rules. (nodus 0.2.0a2 predates this check.)
    """
    from . import __version__
    from .store import JOB_SCHEMA

    fmt = spec.get("schema")
    if isinstance(fmt, int) and fmt > JOB_SCHEMA:
        return (f"{S.HELD_BY_NEWER} (job schema {fmt}); nodus {__version__} understands schema {JOB_SCHEMA} "
                "and leaves it waiting for a version that does")
    return None


def _cannot_ever(store, r, spec, need, lim, needs, res, now) -> str | None:
    """Why a ready job can't start now regardless of what else runs (too wide, resource missing,
    window closed). Such jobs wait without blocking lower-priority ones."""
    for p in (SL.pools(r["project"], lim) if need else []):
        if need > lim[p]:
            return f"needs {need} slots but the {SL.pool_label(p)} limit is {lim[p]}"
    for name, k in needs.items():
        cfg = res.get(name)
        if cfg is None:
            return f"needs resource {name!r}, which is not defined (nodus resource add {name} N)"
        if k > cfg["capacity"]:
            return f"needs {name}={k} but its capacity is {cfg['capacity']}"
        ws = W.parse_all(cfg.get("windows"))
        if not ws:
            continue
        is_open, change = W.state(ws, now)
        if not is_open:
            if change:
                schedule_tick(store, change)
            return f"{name} window closed; opens {W.describe(change, now)}"
        if spec.get("within_window") and spec.get("time_limit") and change and now + spec["time_limit"] > change:
            nxt = W.state(ws, change + 1)[1]
            if nxt:
                schedule_tick(store, nxt)
            return (f"would not finish before the {name} window closes at {W.describe(change, now)} "
                    f"(time limit {fmt_duration(spec['time_limit'])}); waiting for the next one")
    return None


def _enforce_windows(store, res: dict, now: float) -> None:
    """Jobs still running when a window of a resource they hold closes: record it, and stop them
    if the resource says so (on_close = "stop")."""
    from . import api

    windowed = {n for n, c in res.items() if c.get("windows")}
    if not windowed:
        return
    q = ("SELECT id, needs, attempts FROM jobs WHERE kind='task' AND needs IS NOT NULL AND state IN (%s)"
         % ",".join("?" * len(S.LAUNCHED)))
    for r in store.db.execute(q, tuple(S.LAUNCHED)).fetchall():
        for name in json.loads(r["needs"]):
            if name not in windowed or W.state(W.parse_all(res[name]["windows"]), now)[0]:
                continue
            n = r["attempts"]
            seen = {(e["type"], e.get("resource")) for e in store.events(r["id"]) if e.get("attempt") == n}
            stop = res[name].get("on_close") == "stop"
            kind = "stopped_by_policy" if stop else "window_closed"
            if (kind, name) in seen:
                continue
            if stop:
                store.add_event(r["id"], kind, attempt=n, resource=name,
                                reason=f"stopped: the {name} window closed (on_close = stop)")
                api.cancel([r["id"]], store)
            else:
                store.add_event(r["id"], kind, attempt=n, resource=name,
                                reason=f"still running when the {name} window closed (on_close = warn)")
            store.refresh(r["id"])


def _cleanup_flow_envs(store) -> None:
    """A flow's shared env.json is only needed while some of its tasks may still launch."""
    for r in store.db.execute("SELECT id FROM jobs WHERE kind='flow' AND state NOT IN (?, ?)",
                              (S.WAITING, S.RUNNING)).fetchall():
        try:
            os.unlink(os.path.join(store.job_dir(r["id"]), "env.json"))
        except FileNotFoundError:
            pass


def ensure_tick_within(store, seconds: float) -> None:
    """Schedule a tick in *seconds* unless one is already due within that time."""
    from ._shim import boot_id
    from .util import read_json

    now = time.time()
    rec = read_json(os.path.join(store.home, "timers.json")) or {}
    if rec.get("boot_id") == boot_id() and any(now < t <= now + seconds for t in rec.get("at", [])):
        return
    schedule_tick(store, now + seconds)


def schedule_tick(store, when: float) -> None:
    """Make sure a tick happens at *when* (epoch seconds): time conditions, resource windows.
    Instants already scheduled since the last boot are not scheduled again (timers.json)."""
    from ._shim import boot_id, write_json_atomic
    from .util import read_json

    when = float(int(when) + 1)
    now = time.time()
    path = os.path.join(store.home, "timers.json")
    with store.lock():
        rec = read_json(path) or {}
        boot = boot_id()
        pending = [t for t in rec.get("at", []) if t > now] if rec.get("boot_id") == boot else []
        if when in pending:
            return
        write_json_atomic(path, {"boot_id": boot, "at": sorted(pending + [when])})
    delay = max(1, int(when - now) + 1)
    cmd = L.tick_command(store.home)
    if L.choose_tier(None) == L.TIER_SYSTEMD:
        unit = f"nodus-{store.store_id}-tick-{int(when)}"
        env = dict(os.environ)
        env.setdefault("XDG_RUNTIME_DIR", L.runtime_dir())
        subprocess.run(["systemd-run", "--user", "--quiet", f"--unit={unit}", f"--on-active={delay}s",
                        "--timer-property=AccuracySec=1s", "--collect", "--", *cmd],
                       capture_output=True, timeout=30, env=env, stdin=subprocess.DEVNULL)
        return  # an existing unit with the same name already covers this instant
    sleeper = [sys.executable, "-I", "-c",
               "import os,sys,time;time.sleep(float(sys.argv[1]));os.execv(sys.argv[2],sys.argv[2:])",
               str(delay), *cmd]
    p = subprocess.Popen(sleeper, cwd="/", start_new_session=True, stdin=subprocess.DEVNULL,
                         stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, close_fds=True)
    p.returncode = 0
