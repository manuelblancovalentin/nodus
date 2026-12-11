"""Where this installation keeps its files: ``nodus paths``.

A wheel installs, besides the package, these shared files under the environment's ``share/``:

- ``share/man/man1/nodus.1``: the man page;
- ``share/nodus/tldr/nodus.md``: the tldr page;
- ``share/nodus/skills/<name>/SKILL.md``: the agent skills, plus ``skills/README.md``.

Where ``share/`` is depends on how nodus was installed: a venv, pipx (personal or ``--global``),
``pip --user``, uv tool, or ``/opt``. So the files are found through this distribution's own
install record, never by guessing a prefix. A source checkout (an editable or ``PYTHONPATH``
run) uses the checkout's copies instead. Nothing here creates or changes anything.
"""

from __future__ import annotations

import os
import sys

PKG = os.path.dirname(os.path.abspath(__file__))
SHARED = {"man": "share/man/man1/nodus.1", "tldr": "share/nodus/tldr/nodus.md", "skills": "share/nodus/skills"}
CHECKOUT = {"man": "man/nodus.1", "tldr": "docs/tldr/nodus.md", "skills": "skills"}


def _installed() -> dict[str, str]:
    """Shared files from this distribution's RECORD, if it is the one this code was imported from."""
    try:
        from importlib import metadata

        dist = metadata.distribution("nodus")
        if os.path.realpath(str(dist.locate_file("nodus/__init__.py"))) != os.path.realpath(
                os.path.join(PKG, "__init__.py")):
            return {}  # another nodus distribution (e.g. a legacy one elsewhere on sys.path)
        out: dict[str, str] = {}
        for f in dist.files or ():
            s = str(f).replace(os.sep, "/")
            for key, tail in SHARED.items():
                i = s.find(tail)
                if i >= 0 and key not in out:  # the record path up to the tail: a file, or the skills dir
                    out[key] = os.path.normpath(str(dist.locate_file(s[:i] + tail)))
        return {k: v for k, v in out.items() if os.path.exists(v)}
    except Exception:  # noqa: BLE001 - metadata missing or unreadable: fall back to the checkout
        return {}


def paths() -> dict:
    found = _installed()
    root = os.path.dirname(os.path.dirname(PKG))  # src/nodus -> the checkout, when run from source
    for key, rel in CHECKOUT.items():
        p = os.path.join(root, rel)
        if key not in found and os.path.exists(p):
            found[key] = p
    from .store import default_home

    skills = found.get("skills")
    return {
        "python": sys.executable,
        "package": PKG,
        "man": found.get("man"),
        "tldr": found.get("tldr"),
        "skills": skills,
        "skill_names": sorted(d for d in os.listdir(skills) if os.path.isfile(os.path.join(skills, d, "SKILL.md")))
        if skills else [],
        "store": default_home(),
    }
