"""What happened while you were away: jobs that ended since you last looked, and what is running.

"Last looked" is per store and per user, kept in the list of stores (``stores.py``): the panel
records it when it opens and closes, and so does ``nodus recap``. Read-only mode reads it but
never moves it.
"""

from __future__ import annotations

import time

from . import states as S
from . import stores as R

GOOD = (S.SUCCEEDED,)


def last_seen(home: str) -> float | None:
    return (R.known().get(home) or {}).get("seen")


def mark_seen(home: str, now: float | None = None) -> None:
    from . import policy

    if policy.read_only():
        return
    now = time.time() if now is None else now
    try:
        stores = R.known()
        cur = stores.get(home) or {"first": now, "last": now}
        cur["seen"] = now
        stores[home] = cur
        R._save(stores)
    except OSError:
        pass


def summary(store, since: float, now: float | None = None, project: str | None = None) -> dict:
    """{'since', 'succeeded', 'failed', 'running'}: lists of {id, label, state, ended} (newest
    first). 'failed' holds every end that is not a success: failed, dependency_failed, lost,
    cancelled, skipped."""
    now = time.time() if now is None else now
    q = "SELECT id, state, ended FROM jobs WHERE kind='task' AND ended > ? AND ended <= ?"
    args: list = [since, now]
    if project:
        q += " AND project=?"
        args.append(project)
    out: dict = {"since": since, "succeeded": [], "failed": [], "running": []}
    for r in store.db.execute(q + " ORDER BY ended DESC", args):
        item = {"id": r["id"], "label": store.label(r["id"]), "state": r["state"], "ended": r["ended"]}
        if r["state"] in GOOD:
            out["succeeded"].append(item)
        elif r["state"] in S.TERMINAL:
            out["failed"].append(item)
    launched = tuple(S.LAUNCHED)
    q = f"SELECT id, state FROM jobs WHERE kind='task' AND state IN ({','.join('?' * len(launched))})"
    args = list(launched)
    if project:
        q += " AND project=?"
        args.append(project)
    for r in store.db.execute(q + " ORDER BY id DESC", args):
        out["running"].append({"id": r["id"], "label": store.label(r["id"]), "state": r["state"], "ended": None})
    return out


def worth_showing(s: dict) -> bool:
    return bool(s["succeeded"] or s["failed"])
