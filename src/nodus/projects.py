"""Per-project settings, kept in ``<store>/projects.json`` (the file is the truth, like
``limits.json``). Today one setting: how ``adopt`` observes the project's processes by default::

    {"schema": 1, "projects": {"trial": {"observe": "blind", "set_at": 1765450000.0,
                                          "history": [{"observe": "blind", "at": 1765450000.0}]}}}

The setting is a floor: ``adopt`` is at least that strict, never less (a stricter flag is fine), and
weakening it is a change of the setting, recorded in its history, that affects only later
adoptions. nodus 0.2.0a4 and earlier ignore this file.
"""

from __future__ import annotations

import os
import time

from ._shim import write_json_atomic
from .util import read_json

FILE = "projects.json"
OBSERVE = ("normal", "no-log", "blind")  # weakest to strictest


def _path(store) -> str:
    return os.path.join(store.home, FILE)


def settings(store) -> dict[str, dict]:
    """Every project's settings: {project: {"observe": ..., "set_at": ..., "history": [...]}}."""
    data = read_json(_path(store)) or {}
    return {str(k): dict(v) for k, v in (data.get("projects") or {}).items() if isinstance(v, dict)}


def observe_floor(store, project: str | None) -> str:
    """How strictly *project*'s processes are observed at least: normal, no-log or blind."""
    level = (settings(store).get(project or "") or {}).get("observe", "normal")
    return level if level in OBSERVE else "blind"  # a value we don't know: the strictest


def stricter(a: str, b: str) -> str:
    return a if OBSERVE.index(a) >= OBSERVE.index(b) else b


def set_observe(store, project: str, level: str, note: str | None = None) -> dict:
    """Set *project*'s observe floor. Returns its settings."""
    from . import policy
    from .jobspec import check_project

    policy.guard("changing project settings")
    project = check_project(project.removeprefix("@"))
    level = level.replace("_", "-")
    if level not in OBSERVE:
        raise ValueError(f"--observe takes {', '.join(OBSERVE)}, not {level!r}")
    with store.lock():
        data = read_json(_path(store)) or {}
        projects = data.get("projects") or {}
        cur = dict(projects.get(project) or {})
        now = round(time.time(), 3)
        hist = list(cur.get("history") or [])
        hist.append({"observe": level, "at": now, **({"note": note} if note else {})})
        cur.update(observe=level, set_at=now, history=hist)
        projects[project] = cur
        write_json_atomic(_path(store), {"schema": 1, "projects": projects})
        store.add_store_event("project_setting", project=project, observe=level)
    return cur
