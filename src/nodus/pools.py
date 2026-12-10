"""Slot pools: how many jobs may run at once, store-wide and per project.

Limits live in ``<store>/limits.json`` (the file is the truth, like everything else)::

    {"slots": {"": 14, "vision": 4}}     # "" = the whole store

Each job takes ``slots`` units (default 1, 0 = never waits for a slot) from every pool that
applies to it: the store-wide pool and its project's pool, when those have limits. A job runs
only when it fits in all of them. Admission is by priority (higher first), then by id; once a
job does not fit in a pool, lower-priority jobs cannot overtake it in that pool, so wide jobs
are never starved by a stream of narrow ones. Limits only gate admission: lowering one never
stops running jobs.
"""

from __future__ import annotations

import os

from . import states as S
from ._shim import write_json_atomic
from .util import read_json

FILE = "limits.json"
STORE = ""  # pool key for the store-wide limit


def _path(store) -> str:
    return os.path.join(store.home, FILE)


def limits(store) -> dict[str, int]:
    data = read_json(_path(store)) or {}
    return {str(k): int(v) for k, v in (data.get("slots") or {}).items()}


def set_limit(store, n: int | None, project: str | None = None) -> dict[str, int]:
    """Set (or with n=None remove) the store-wide limit, or a project's limit."""
    from . import policy

    policy.guard("changing slot limits")
    if n is not None and (not isinstance(n, int) or n < 1):
        raise ValueError("a slot limit must be a whole number >= 1 (or none to remove it)")
    key = project or STORE
    with store.lock():
        data = read_json(_path(store)) or {}
        slots = {str(k): int(v) for k, v in (data.get("slots") or {}).items()}
        if n is None:
            slots.pop(key, None)
        else:
            slots[key] = n
        data["slots"] = slots
        write_json_atomic(_path(store), data)
        store.add_store_event("slots", pool=key, limit=n)
    return slots


def pools(project: str, lim: dict[str, int]) -> list[str]:
    return [p for p in (STORE, project) if p in lim]


def pool_label(pool: str) -> str:
    return "store" if pool == STORE else f"project {pool}"


def usage(store) -> dict[str, int]:
    """Slots in use per pool key (store-wide under '', and per project)."""
    q = ("SELECT project, COALESCE(SUM(slots), 0) n FROM jobs WHERE kind='task' AND state IN (%s) GROUP BY project"
         % ",".join("?" * len(S.LAUNCHED)))
    out: dict[str, int] = {STORE: 0}
    for r in store.db.execute(q, tuple(S.LAUNCHED)):
        out[r["project"]] = r["n"]
        out[STORE] += r["n"]
    return out


def summary(store) -> list[dict]:
    """One row per pool with a limit, plus the store row: limit, used, queued."""
    lim = limits(store)
    used = usage(store)
    queued: dict[str, int] = {}
    for r in store.db.execute("SELECT project, COUNT(*) n FROM jobs WHERE kind='task' AND state=? "
                              "AND queue IS NOT NULL GROUP BY project", (S.WAITING,)):
        queued[r["project"]] = r["n"]
        queued[STORE] = queued.get(STORE, 0) + r["n"]
    keys = [STORE] + sorted(k for k in set(lim) | {k for k in used if used[k]} if k != STORE)
    return [{"pool": k, "label": pool_label(k), "limit": lim.get(k), "used": used.get(k, 0),
             "queued": queued.get(k, 0)} for k in keys]
