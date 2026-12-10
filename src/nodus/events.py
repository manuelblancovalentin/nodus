"""Local notifications: opt-in, durable, deduplicated, explicitly acknowledged.

Off unless enabled for a store (``nodus notify on``). When on, nodus records settled facts as
events in ``<store>/events/<id>.json``:

* ``observation.ended``: an observed process is gone. This is *not* a job outcome.
* ``job.completed`` / ``job.failed`` / ``job.checkpoint`` / ``job.retry``: what an observed job's
  owner recorded (its completion record). Only these confirm how observed work ended.
* ``job.<state>`` for jobs nodus runs (``job.succeeded``, ``job.failed``, ``job.unknown``, ...),
  and ``job.resolved_<state>`` when someone records an outcome.

**Ids and deduplication.** An event's id is derived from the store's id and a key naming the
fact, such as ``obs:12:3:ended`` (job 12, attempt 3). Its file is created exclusively. Retries, concurrent
writers (the watcher, any command that refreshes the job) and restarts therefore produce exactly
one event per fact.

**Acknowledgement** is explicit (``nodus notify ack``). It creates ``<id>.ack`` and is never
implied by looking.

**Blinded projects** (``nodus notify on --blinded PROJECT``) get only ``activity.ended``, with
the job's opaque id. No names and no outcomes.

Nothing is sent anywhere: delivery to other channels, and executable triggers, are future work
(see docs/design.md).
"""

from __future__ import annotations

import json
import os
import time

from ._shim import write_json_atomic
from .util import read_json


def config(home: str) -> dict:
    return read_json(os.path.join(home, "notify.json")) or {"enabled": False, "blinded_projects": []}


def configure(home: str, enabled: bool | None = None, blinded_add=(), blinded_remove=()) -> dict:
    from . import policy

    policy.guard("changing notification settings")
    cfg = config(home)
    if enabled is not None:
        if enabled and not cfg.get("enabled"):
            cfg["since"] = round(time.time(), 3)  # facts settled before this are not announced
        cfg["enabled"] = bool(enabled)
    bl = [p for p in cfg.get("blinded_projects") or [] if p not in blinded_remove]
    cfg["blinded_projects"] = bl + [p for p in blinded_add if p not in bl]
    write_json_atomic(os.path.join(home, "notify.json"), cfg)
    return cfg


def list_events(home: str, unacknowledged: bool = True) -> list[dict]:
    d = os.path.join(home, "events")
    try:
        names = os.listdir(d)
    except FileNotFoundError:
        return []
    acked = {n[:-4] for n in names if n.endswith(".ack")}
    out = []
    for n in names:
        if not n.endswith(".json"):
            continue
        eid = n[:-5]
        if unacknowledged and eid in acked:
            continue
        try:
            with open(os.path.join(d, n)) as f:
                ev = json.loads(f.read())
        except (OSError, ValueError):
            continue
        ev["acknowledged"] = eid in acked
        out.append(ev)
    return sorted(out, key=lambda e: (e.get("t") or 0, e.get("id")))


def acknowledge(home: str, ids) -> list[tuple[str, str]]:
    """Acknowledge events by id (or unique prefix). Idempotent."""
    d = os.path.join(home, "events")
    known = {e["id"] for e in list_events(home, unacknowledged=False)}
    out = []
    for want in ids:
        hits = [k for k in known if k.startswith(want)]
        if len(hits) != 1:
            out.append((want, "no such event" if not hits else f"ambiguous: {len(hits)} events start with it"))
            continue
        path = os.path.join(d, hits[0] + ".ack")
        try:
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            os.close(fd)
            out.append((hits[0], "acknowledged"))
        except FileExistsError:
            out.append((hits[0], "already acknowledged"))
    return out
