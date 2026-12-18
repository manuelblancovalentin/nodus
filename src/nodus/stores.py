"""The stores this user has used from the command line, so they can be found again.

``$NODUS_STORES_FILE`` (default ``$XDG_STATE_HOME/nodus-stores.json``):
``{"stores": {path: {"first": t, "last": t}}}``. Only paths and times; nothing from inside a store.
The command line records the store it opens (at most once an hour per store); job supervisors and
the Python API never write it, and neither does read-only mode.
"""

from __future__ import annotations

import os
import time

from ._shim import write_json_atomic
from .util import read_json

TOUCH_EVERY = 3600.0


def registry_path() -> str:
    if os.environ.get("NODUS_STORES_FILE"):
        return os.path.abspath(os.path.expanduser(os.environ["NODUS_STORES_FILE"]))
    base = os.environ.get("XDG_STATE_HOME") or os.path.expanduser("~/.local/state")
    return os.path.join(base, "nodus-stores.json")


def known() -> dict[str, dict]:
    return dict((read_json(registry_path()) or {}).get("stores") or {})


def _save(stores: dict) -> None:
    path = registry_path()
    os.makedirs(os.path.dirname(path), mode=0o700, exist_ok=True)
    write_json_atomic(path, {"stores": stores}, mode=0o600)


def touch(home: str, now: float | None = None) -> None:
    """Record that *home* was used. Never raises."""
    from . import policy

    if policy.read_only():
        return
    now = time.time() if now is None else now
    try:
        stores = known()
        cur = stores.get(home)
        if cur and now - cur.get("last", 0) < TOUCH_EVERY:
            return
        stores[home] = {"first": (cur or {}).get("first", now), "last": now}
        _save(stores)
    except OSError:
        pass


def forget(home: str) -> bool:
    stores = known()
    if stores.pop(os.path.abspath(os.path.expanduser(home)), None) is None:
        return False
    _save(stores)
    return True


def describe(home: str) -> dict:
    """What a store holds: job counts by state and by project. Opens nothing that is not a store."""
    info: dict = {"path": home, "exists": os.path.isfile(os.path.join(home, "store.json"))}
    if not info["exists"]:
        return info
    try:
        from .store import Store

        st = Store(home)
        info["states"] = {r["state"]: r["n"] for r in st.db.execute(
            "SELECT state, COUNT(*) n FROM jobs WHERE kind='task' GROUP BY state")}
        from . import states as S

        active = tuple(S.ACTIVE)
        info["projects"] = {r["project"]: {"jobs": r["n"], "active": r["active"] or 0, "archived": r["arch"] or 0}
                            for r in st.db.execute(
            f"SELECT project, COUNT(*) n, SUM(state IN ({','.join('?' * len(active))})) active, "
            "SUM(archived) arch FROM jobs WHERE kind='task' GROUP BY project ORDER BY project", active)}
        info["jobs"] = sum(info["states"].values())
    except Exception as e:  # noqa: BLE001 - another user's store, a newer schema, ...
        info["error"] = str(e)
    return info
