"""Archiving finished jobs automatically, by age, per store.

A store's policy lives in ``<store>/archive.json``:
``{"after": {"succeeded": 259200, "failed": 1209600}, "last_run": t, "history": [...]}``,
seconds after a job ended for each kind of end. Archiving only hides a job from ``ls`` and the
panel (an ``archived`` event, ``auto: true``); its files stay, ``ls --archived`` shows it and
``nodus archive --undo`` brings it back. The policy is applied at most once an hour, by whatever
nodus command or panel runs next; read-only processes never apply it.

Packing (off by default; ``"pack_after"`` in the same file, or ``nodus archive --pack``) then
keeps an archived job's records in one zip and its logs gzipped (``jobfiles.py``). The hourly pass
starts it in a detached low-priority process, for at most PACK_EVERY_S seconds at a time.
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
        write_json_atomic(path, {"after": after, "last_run": rec.get("last_run"), "history": hist[-50:],
                                 **({"pack_after": rec["pack_after"]} if "pack_after" in rec else {})})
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
    try:
        start_packing(store)
    except Exception:  # noqa: BLE001 - packing is an optimisation: the next pass tries again
        pass
    return done


# --------------------------------------------------------------------------- packing (jobfiles.py)

PACK_EVERY_S = 30.0  # an automatic packing pass stops after this long (the rest waits for the next)


def pack_after(store) -> float | None:
    """Seconds after archiving that a job is packed automatically; None: off (the default)."""
    return (read_json(os.path.join(store.home, FILE)) or {}).get("pack_after")


def set_pack_after(store, secs: float | None) -> None:
    from . import policy as P

    P.guard("change the packing policy")
    path = os.path.join(store.home, FILE)
    with store.lock():
        rec = read_json(path)
        rec = {"after": dict(DEFAULT), "history": []} if rec is None else rec
        rec["pack_after"] = secs
        write_json_atomic(path, rec)
    store.add_store_event("pack_policy", pack_after=secs)


def archived_at(store, job_id: int) -> float | None:
    marks = [e for e in store.events(job_id) if e["type"] in ("archived", "unarchived")]
    return marks[-1]["t"] if marks and marks[-1]["type"] == "archived" else None


def packable(store, job_id: int) -> str | None:
    """Why a job cannot be packed now, or None when it can: archived, ended, nothing of it alive,
    and nothing still waits on it."""
    row = store.db.execute("SELECT state, archived, kind, parent FROM jobs WHERE id=?", (job_id,)).fetchone()
    if row is None:
        return "no such job"
    top = row["parent"] or job_id
    trow = row if top == job_id else store.db.execute("SELECT archived FROM jobs WHERE id=?", (top,)).fetchone()
    if not trow or not trow["archived"]:
        return "not archived"
    if row["state"] not in S.TERMINAL:
        return f"still {row['state']}"
    waiting = store.db.execute(
        "SELECT COUNT(*) FROM deps d JOIN jobs j ON j.id=d.job WHERE d.dep=? AND j.state NOT IN (%s)"
        % ",".join("?" * len(S.TERMINAL)), (job_id, *S.TERMINAL)).fetchone()[0]
    if waiting:
        return f"{waiting} job(s) still depend on it"
    return None


def is_packed(store, job_id: int) -> bool:
    d = store.job_dir(job_id)
    return os.path.exists(os.path.join(d, "meta.zip")) and not os.path.exists(os.path.join(d, "spec.json"))


def pack_one(store, job_id: int) -> dict:
    """Pack one job (and, for a flow, its tasks). Returns {"files": (before, after), "bytes": ...}."""
    from . import blinded, jobfiles

    ids = [job_id] + [r["id"] for r in store.db.execute("SELECT id FROM jobs WHERE parent=?", (job_id,))]
    tot = {"files": [0, 0], "bytes": [0, 0]}
    with store.lock():
        why = next((w for w in (packable(store, j) for j in ids) if w), None)
        if why:
            raise ValueError(why)
        _mark_store(store)
        for j in ids:
            if is_packed(store, j):
                continue
            store.opaque(j)  # public.json exists (older jobs lack it)
            d = store.job_dir(j)
            pub = read_json(os.path.join(d, "public.json")) or {}
            frozen = blinded.attempt_fields(d, pub) if pub.get("kind") != "flow" else None
            r = jobfiles.pack(d, frozen)
            for k in tot:
                tot[k][0] += r[k][0]
                tot[k][1] += r[k][1]
    return {k: tuple(v) for k, v in tot.items()}


def _mark_store(store) -> None:
    """Record in store.json that jobs are packed: every nodus using this store must be 0.4.0+."""
    path = os.path.join(store.home, "store.json")
    meta = read_json(path) or {}
    if not meta.get("packed"):
        meta["packed"] = True
        write_json_atomic(path, meta)


def due(store, now: float | None = None) -> list[int]:
    """Top-level archived jobs that the pack_after policy says to pack now."""
    after = pack_after(store)
    if after is None:
        return []
    now = time.time() if now is None else now
    out = []
    for r in store.db.execute("SELECT id FROM jobs WHERE parent IS NULL AND archived=1 ORDER BY id"):
        if is_packed(store, r["id"]):
            continue
        t = archived_at(store, r["id"])
        if t is not None and now - t >= after and packable(store, r["id"]) is None:
            out.append(r["id"])
    return out


def pack_due(store, budget_s: float = PACK_EVERY_S) -> list[int]:
    """Pack due jobs for at most *budget_s* seconds."""
    start, done = time.time(), []
    for j in due(store):
        if time.time() - start > budget_s:
            break
        try:
            pack_one(store, j)
            done.append(j)
        except (OSError, ValueError):
            continue  # left as it is (a plain file always wins); the next pass tries again
    return done


def start_packing(store) -> bool:
    """From the hourly archiving pass: pack due jobs in a detached, low-priority process, so the
    command that happened to run the pass does not wait."""
    if pack_after(store) is None or not due(store):
        return False
    import subprocess
    import sys

    from .launch import PKG_PARENT

    code = ("import os,sys;sys.path.insert(0,sys.argv[1]);os.nice(10);from nodus.cli import main;"
            "sys.exit(main(['--home',sys.argv[2],'archive','--pack-due']))")
    subprocess.Popen([sys.executable, "-I", "-c", code, PKG_PARENT, store.home], cwd="/", start_new_session=True,
                     stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, close_fds=True)
    return True
