"""Named resources: counted things jobs need (GPUs, licences, boards), optionally with device ids
and time windows. Definitions live in ``<store>/resources.json`` (the file is the truth)::

    {"gpu":    {"capacity": 4, "devices": ["0", "1", "2", "3"], "env": "CUDA_VISIBLE_DEVICES"},
     "vivado": {"capacity": 2},
     "zcu104": {"capacity": 1, "windows": ["MO-FR 14:00-18:00", "daily 22:00-06:00"], "on_close": "stop"}}

A job asks with ``needs = {"gpu": 2}``. It is admitted only when every resource it needs has room
(and an open window); with ``devices`` it is given specific free ones, passed to the job in
``env`` (if set) and always in ``NODUS_RESOURCE_<NAME>``, and recorded in the attempt's
``intent.json``. Like slots, resources gate admission in priority order and never preempt, except
that a window may be configured to stop jobs still running when it closes (``on_close = "stop"``;
the default ``"warn"`` only records it).
"""

from __future__ import annotations

import json
import os
import re

from . import states as S
from . import windows as W
from ._shim import write_json_atomic
from .util import read_json

FILE = "resources.json"
NAME_RE = re.compile(r"[A-Za-z][A-Za-z0-9_.-]{0,62}")
ON_CLOSE = ("warn", "stop")


class ResourceError(ValueError):
    pass


def _path(store) -> str:
    return os.path.join(store.home, FILE)


def load(store) -> dict[str, dict]:
    return read_json(_path(store)) or {}


def env_name(name: str) -> str:
    return "NODUS_RESOURCE_" + re.sub(r"[^A-Za-z0-9]", "_", name).upper()


def define(store, name: str, capacity: int | None = None, *, devices=None, env: str | None = None,
           windows=None, on_close: str | None = None) -> dict:
    """Add a resource or update the given fields of an existing one. With devices, the capacity
    defaults to their number."""
    from . import policy

    policy.guard("defining a resource")
    if not NAME_RE.fullmatch(name or ""):
        raise ResourceError(f"bad resource name {name!r} (letters, digits, _ . -; starting with a letter)")
    with store.lock():
        data = load(store)
        cur = dict(data.get(name) or {})
        if devices is not None:
            devs = [str(d).strip() for d in (devices.split(",") if isinstance(devices, str) else devices)]
            devs = [d for d in devs if d]
            if len(set(devs)) != len(devs) or not devs:
                raise ResourceError("devices must be a non-empty list of distinct ids")
            cur["devices"] = devs
            if capacity is None:
                capacity = len(devs)
        if capacity is not None:
            if isinstance(capacity, bool) or int(capacity) < 1:
                raise ResourceError("capacity must be a whole number >= 1")
            cur["capacity"] = int(capacity)
        if "capacity" not in cur:
            raise ResourceError(f"resource {name!r} needs a capacity (or --devices)")
        if cur.get("devices") and cur["capacity"] != len(cur["devices"]):
            raise ResourceError(f"{name}: capacity {cur['capacity']} but {len(cur['devices'])} devices")
        if env is not None:
            if env and not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", env):
                raise ResourceError(f"bad environment variable name {env!r}")
            cur["env"] = env or None
        if windows is not None:
            W.parse_all(windows)  # validate
            cur["windows"] = list(windows)
        if on_close is not None:
            if on_close not in ON_CLOSE:
                raise ResourceError(f"on_close must be one of {', '.join(ON_CLOSE)}")
            cur["on_close"] = on_close
        data[name] = cur
        write_json_atomic(_path(store), data)
        store.add_store_event("resource", name=name, value=cur)
    return cur


def remove(store, name: str) -> None:
    from . import policy

    policy.guard("removing a resource")
    with store.lock():
        data = load(store)
        if name not in data:
            raise ResourceError(f"no resource named {name!r}")
        del data[name]
        write_json_atomic(_path(store), data)
        store.add_store_event("resource", name=name, value=None)


def check_needs(store, needs) -> dict[str, int]:
    """Validate a job's needs against the defined resources: {'gpu': 2}, 'gpu=2,vivado' or a list."""
    if not needs:
        return {}
    if isinstance(needs, str):
        needs = [needs]
    if isinstance(needs, (list, tuple)):
        out: dict[str, int] = {}
        for item in needs:
            for part in str(item).split(","):
                part = part.strip()
                if not part:
                    continue
                name, _, n = (x.strip() for x in part.partition("="))
                if n and not n.isdigit():
                    raise ResourceError(f"bad need {part!r} (use NAME or NAME=COUNT, e.g. gpu=2)")
                out[name] = out.get(name, 0) + (int(n) if n else 1)
        needs = out
    if not isinstance(needs, dict):
        raise ResourceError(f"needs must map resource names to counts, not {needs!r}")
    defined = load(store)
    out = {}
    for name, n in needs.items():
        if isinstance(n, bool) or not isinstance(n, int) or n < 1:
            raise ResourceError(f"needs {name}={n!r}: the count must be a whole number >= 1")
        if name not in defined:
            known = ", ".join(sorted(defined)) or "none yet"
            raise ResourceError(f"unknown resource {name!r} (defined: {known}); add it with "
                                f"`nodus resource add {name} CAPACITY`")
        if n > defined[name]["capacity"]:
            raise ResourceError(f"needs {name}={n} but its capacity is {defined[name]['capacity']}")
        out[name] = n
    return out


def usage(store) -> tuple[dict[str, int], dict[str, set]]:
    """Units in use per resource, and device ids held, by launched jobs."""
    used: dict[str, int] = {}
    held: dict[str, set] = {}
    q = ("SELECT needs, alloc FROM jobs WHERE kind='task' AND needs IS NOT NULL AND state IN (%s)"
         % ",".join("?" * len(S.LAUNCHED)))
    for r in store.db.execute(q, tuple(S.LAUNCHED)):
        for name, n in json.loads(r["needs"]).items():
            used[name] = used.get(name, 0) + n
        for name, a in json.loads(r["alloc"] or "{}").items():
            held.setdefault(name, set()).update(a.get("devices") or [])
    return used, held


def allocate(cfgs: dict, needs: dict[str, int], held: dict[str, set]) -> tuple[dict, dict]:
    """Pick devices for *needs*. Returns (alloc record, environment variables for the job)."""
    alloc, env = {}, {}
    for name, n in needs.items():
        cfg = cfgs[name]
        devs = [d for d in cfg.get("devices") or [] if d not in held.get(name, set())][:n] if cfg.get("devices") else []
        alloc[name] = {"n": n, "devices": devs}
        value = ",".join(devs) if cfg.get("devices") else str(n)
        env[env_name(name)] = value
        if cfg.get("env") and cfg.get("devices"):
            env[cfg["env"]] = value
    return alloc, env


def summary(store, now: float) -> list[dict]:
    cfgs = load(store)
    used, held = usage(store)
    queued: dict[str, int] = {}
    for r in store.db.execute("SELECT needs FROM jobs WHERE kind='task' AND state=? AND needs IS NOT NULL "
                              "AND queue IS NOT NULL", (S.WAITING,)):
        for name in json.loads(r["needs"]):
            queued[name] = queued.get(name, 0) + 1
    out = []
    for name in sorted(cfgs):
        c = cfgs[name]
        ws = W.parse_all(c.get("windows"))
        is_open, change = W.state(ws, now)
        out.append({"name": name, "capacity": c["capacity"], "used": used.get(name, 0),
                    "queued": queued.get(name, 0), "devices": c.get("devices"),
                    "held": sorted(held.get(name, set())), "env": c.get("env"), "windows": c.get("windows") or [],
                    "on_close": c.get("on_close", "warn"), "open": is_open, "change": change})
    return out
