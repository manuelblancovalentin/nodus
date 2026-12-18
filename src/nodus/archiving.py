"""Archiving finished jobs automatically, by age, per store.

A store's policy lives in ``<store>/archive.json``:
``{"after": {"succeeded": 259200, "failed": 1209600}, "last_run": t, "history": [...]}``,
seconds after a job ended for each kind of end. Archiving only hides a job from ``ls`` and the
panel (an ``archived`` event, ``auto: true``); its files stay, ``ls --archived`` shows it and
``nodus archive --undo`` brings it back. The policy is applied at most once an hour, by whatever
nodus command or panel runs next; read-only processes never apply it.
"""

from __future__ import annotations

import os
import time

from . import states as S
from ._shim import write_json_atomic
from .util import read_json

FILE = "archive.json"
EVERY = 3600.0  # apply at most this often
KINDS = ("succeeded", "cancelled", "skipped", "failed")  # failed: every other end
DEFAULT = {"succeeded": 3 * 86400, "cancelled": 3 * 86400, "skipped": 3 * 86400, "failed": 14 * 86400}


def fmt(seconds: float) -> str:
    for unit, n in (("w", 604800), ("d", 86400), ("h", 3600), ("m", 60)):
        if seconds >= n and seconds % n == 0:
            return f"{int(seconds // n)}{unit}"
    return f"{int(seconds)}s"


def kind_of(state: str) -> str:
    return state if state in ("succeeded", "cancelled", "skipped") else "failed"


def policy(store) -> dict | None:
    """{kind: seconds} in force, or None when automatic archiving is off."""
    rec = read_json(os.path.join(store.home, FILE))
    if rec is None:
        return dict(DEFAULT)
    after = rec.get("after")
    return dict(after) if after else None


def parse_policy(text: str) -> dict | None:
    """'off' -> None; 'default' -> DEFAULT; 'succeeded=3d,failed=2w' -> those kinds changed from the
    default ('all=7d' sets every kind)."""
    from .util import parse_duration

    t = text.strip().lower()
    if t in ("off", "none", "never"):
        return None
    if t in ("default", "on"):
        return dict(DEFAULT)
    out = dict(DEFAULT)
    for part in t.split(","):
        k, sep, v = part.partition("=")
        k = k.strip()
        if not sep or (k not in KINDS and k != "all"):
            raise ValueError(f"not a policy entry: {part!r} (use KIND=DURATION with KIND one of "
                             f"{', '.join(KINDS)} or all, e.g. succeeded=3d,failed=2w; or off)")
        secs = parse_duration(v)
        for kk in (KINDS if k == "all" else (k,)):
            out[kk] = secs
    return out


def set_policy(store, after: dict | None) -> None:
    from . import policy as P

    P.guard("change the archive policy")
    path = os.path.join(store.home, FILE)
    with store.lock():
        rec = read_json(path) or {}
        hist = list(rec.get("history") or [])
        hist.append({"at": time.time(), "after": after})
        write_json_atomic(path, {"after": after, "last_run": rec.get("last_run"), "history": hist[-50:]})
    store.add_store_event("archive_policy", after=after)


def apply(store, now: float | None = None, force: bool = False) -> list[int]:
    """Archive top-level jobs and flows that ended long enough ago. Returns their ids."""
    from . import policy as P

    if P.read_only():
        return []
    now = time.time() if now is None else now
    path = os.path.join(store.home, FILE)
    rec = read_json(path)
    after = dict(DEFAULT) if rec is None else rec.get("after")
    if not after:
        return []
    if not force and rec is not None and rec.get("last_run") and now - rec["last_run"] < EVERY:
        return []
    with store.lock():
        rec = read_json(path)
        if not force and rec is not None and rec.get("last_run") and now - rec["last_run"] < EVERY:
            return []  # another process just did it
        new = dict(rec or {"after": after, "history": []}, last_run=now)
        write_json_atomic(path, new)
        done = []
        terminal = tuple(S.TERMINAL)
        rows = store.db.execute(
            f"SELECT id, state, ended FROM jobs WHERE parent IS NULL AND archived=0 AND ended IS NOT NULL "
            f"AND state IN ({','.join('?' * len(terminal))})", terminal).fetchall()
        for r in rows:
            limit = after.get(kind_of(r["state"]))
            if limit is not None and now - r["ended"] >= limit:
                store.add_event(r["id"], "archived", auto=True)
                store.refresh(r["id"])
                done.append(r["id"])
    return done
