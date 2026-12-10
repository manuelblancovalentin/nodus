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
from . import states as S


def _lookup(store):
    cache: dict[int, tuple[str, bool]] = {}

    def lookup(jid: int):
        if jid not in cache:
            r = store.db.execute("SELECT state, attempts FROM jobs WHERE id=?", (jid,)).fetchone()
            cache[jid] = (r["state"], r["attempts"] > 0) if r else (S.LOST, False)
        return cache[jid]

    return lookup, cache


def _flow_has_room(store, flow_id: int, cache: dict) -> bool:
    if flow_id not in cache:
        sp = store.spec(flow_id)
        cache[flow_id] = [sp.get("max_parallel"), None]
    limit, used = cache[flow_id]
    if not limit:
        return True
    if used is None:
        q = "SELECT COUNT(*) FROM jobs WHERE parent=? AND state IN (%s)" % ",".join("?" * len(S.LAUNCHED))
        used = store.db.execute(q, (flow_id, *S.LAUNCHED)).fetchone()[0]
        cache[flow_id][1] = used
    return used < limit


def tick(store, max_rounds: int = 1000) -> dict:
    launched, ruled_out = [], []
    with store.lock():
        store.refresh_active()
        for _ in range(max_rounds):
            changed = False
            lookup, state_cache = _lookup(store)
            room: dict = {}
            rows = store.db.execute(
                "SELECT id, parent FROM jobs WHERE kind='task' AND state=? AND attempts=0 ORDER BY id",
                (S.WAITING,)).fetchall()
            for r in rows:
                jid = r["id"]
                spec = store.spec(jid)
                cond = spec.get("when")
                verdict = True if not cond else C.evaluate(C.parse(cond), lookup)
                if verdict is None:
                    continue
                if verdict is False:
                    node = C.parse(cond)
                    kind = "dependency_failed" if C.blames_failure(node, lookup) else "skipped"
                    why = "condition can no longer be met: " + C.explain(node, lookup, label=store.label)
                    store.add_event(jid, kind, reason=why)
                    ruled_out.append(jid)
                elif r["parent"] is not None and not _flow_has_room(store, r["parent"], room):
                    continue
                else:
                    L.launch(store, jid, spec)
                    launched.append(jid)
                    if r["parent"] is not None and room.get(r["parent"], [None, None])[1] is not None:
                        room[r["parent"]][1] += 1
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
