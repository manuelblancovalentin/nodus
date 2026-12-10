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

import os
import subprocess
import sys
import time

from . import conditions as C
from . import launch as L
from . import pools as SL
from . import states as S


def _lookup(store):
    cache: dict[int, tuple[str, bool]] = {}

    def lookup(jid: int):
        if jid not in cache:
            r = store.db.execute("SELECT state, attempts FROM jobs WHERE id=?", (jid,)).fetchone()
            cache[jid] = (r["state"], r["attempts"] > 0) if r else (S.LOST, False)
        return cache[jid]

    return lookup, cache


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


def tick(store, max_rounds: int = 1000) -> dict:
    """Admission. Each round: rule out jobs whose condition became false; collect the ready ones
    (condition true); admit them by priority then id while their flow and slot pools have room.
    Repeat until nothing changes, so failures propagate down a whole chain in one tick."""
    launched, ruled_out = [], []
    with store.lock():
        store.refresh_active()
        lim = SL.limits(store)
        for _ in range(max_rounds):
            changed = False
            lookup, state_cache = _lookup(store)
            rows = store.db.execute(
                "SELECT id, parent, project, priority, slots FROM jobs WHERE kind='task' AND state=? AND attempts=0",
                (S.WAITING,)).fetchall()
            ready = []
            for r in rows:
                jid = r["id"]
                spec = store.spec(jid)
                cond = spec.get("when")
                verdict = True if not cond else C.evaluate(C.parse(cond), lookup)
                if verdict is None:
                    store.set_queue(jid, None)
                elif verdict is False:
                    node = C.parse(cond)
                    kind = "dependency_failed" if C.blames_failure(node, lookup) else "skipped"
                    why = "condition can no longer be met: " + C.explain(node, lookup, label=store.label)
                    store.add_event(jid, kind, reason=why)
                    ruled_out.append(jid)
                    store.refresh(jid, spec)
                    state_cache.pop(jid, None)
                    changed = True
                else:
                    ready.append((r, spec))
            ready.sort(key=lambda x: (-x[0]["priority"], x[0]["id"]))
            used = SL.usage(store) if lim else {}
            blocked: set[str] = set()  # pools where a higher-priority job is already waiting
            room: dict = {}
            for r, spec in ready:
                jid, need = r["id"], r["slots"]
                if r["parent"] is not None:
                    limit, running = _flow_room(store, r["parent"], room)
                    if limit and running >= limit:
                        store.set_queue(jid, f"flow is at its max_parallel ({running}/{limit} running)")
                        continue
                ps = SL.pools(r["project"], lim) if need else []
                too_big = [p for p in ps if need > lim[p]]
                if too_big:
                    p = too_big[0]
                    store.set_queue(jid, f"needs {need} slots but the {SL.pool_label(p)} limit is {lim[p]}")
                    continue
                full = [p for p in ps if p in blocked or used.get(p, 0) + need > lim[p]]
                if full:
                    blocked.update(full)
                    p = full[0]
                    store.set_queue(jid, f"waiting for {need} slot{'s' if need != 1 else ''} in the "
                                         f"{SL.pool_label(p)} pool ({used.get(p, 0)}/{lim[p]} in use)"
                                    + (", behind higher-priority jobs" if used.get(p, 0) + need <= lim[p] else ""))
                    continue
                L.launch(store, jid, spec)
                launched.append(jid)
                for p in ps:
                    used[p] = used.get(p, 0) + need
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
    return {"launched": launched, "ruled_out": ruled_out}


def _cleanup_flow_envs(store) -> None:
    """A flow's shared env.json is only needed while some of its tasks may still launch."""
    for r in store.db.execute("SELECT id FROM jobs WHERE kind='flow' AND state NOT IN (?, ?)",
                              (S.WAITING, S.RUNNING)).fetchall():
        try:
            os.unlink(os.path.join(store.job_dir(r["id"]), "env.json"))
        except FileNotFoundError:
            pass


def schedule_tick(store, when: float) -> None:
    """Make sure a tick happens at *when* (epoch seconds), for time conditions."""
    delay = max(1, int(when - time.time()) + 1)
    cmd = L.tick_command(store.home)
    if L.choose_tier(None) == L.TIER_SYSTEMD:
        unit = f"nodus-{store.store_id}-tick-{int(when)}"
        env = dict(os.environ)
        env.setdefault("XDG_RUNTIME_DIR", L.runtime_dir())
        subprocess.run(["systemd-run", "--user", "--quiet", f"--unit={unit}", f"--on-active={delay}s",
                        "--timer-property=AccuracySec=1s", "--", *cmd],
                       capture_output=True, timeout=30, env=env, stdin=subprocess.DEVNULL)
        return  # an existing unit with the same name already covers this instant
    sleeper = [sys.executable, "-I", "-c",
               "import os,sys,time;time.sleep(float(sys.argv[1]));os.execv(sys.argv[2],sys.argv[2:])",
               str(delay), *cmd]
    p = subprocess.Popen(sleeper, cwd="/", start_new_session=True, stdin=subprocess.DEVNULL,
                         stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, close_fds=True)
    p.returncode = 0
