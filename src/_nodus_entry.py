"""Entry point of the ``nodus`` command: nodus runs isolated from the caller's Python environment.

The command is often run from an activated venv or conda environment, or with ``PYTHONPATH``
pointing at a checkout. Python would then let those shadow nodus' own code and dependencies (a
checkout's ``nodus``, an environment's ``textual``). So before importing anything of nodus, this
re-runs the same interpreter in isolated mode (``-I``: no ``PYTHON*`` variables, no current
directory on ``sys.path``).

The one thing ``-I`` takes away that an installation can rely on is the user site-packages, where
``pip install --user`` puts nodus. When this interpreter uses a user site (it is not in a venv, or
the venv sees system packages), the isolated process adds it back at its usual place, ahead of the
system site-packages, as Python itself would have.

Only nodus' own interpreter is isolated: ``os.environ`` is passed on unchanged, so submitted jobs
still get the caller's full environment, ``PYTHONPATH`` included. It works the same whatever wrote
the launcher (pip, uv, pipx; with or without ``-E`` in its shebang), so no installation needs a
patched entry point. It lives outside the ``nodus`` package so that a different ``nodus`` earlier
on ``PYTHONPATH`` cannot replace it. The Python API (``import nodus``) is not affected.
"""

import os
import sys

# argv[1] is the user site to restore ("" for none); the rest are nodus' own arguments
_RUN = """import sys
us = sys.argv.pop(1)
if us:
    import site
    n = len(sys.path)
    site.addsitedir(us)
    added = sys.path[n:]
    del sys.path[n:]
    i = next((k for k, p in enumerate(sys.path) if p.endswith(("site-packages", "dist-packages"))), len(sys.path))
    sys.path[i:i] = added
from nodus.cli import main
sys.exit(main())
"""


def _user_site() -> str:
    """The user site-packages this interpreter would use, or "" if it uses none."""
    import site

    if not site.ENABLE_USER_SITE:
        return ""
    us = site.getusersitepackages()
    return us if os.path.isdir(us) else ""


def _fast_progress(args: list[str]) -> bool:
    """``nodus progress VALUE [-s STEP] [-m MESSAGE]`` from inside a job, without starting nodus.

    A job may report progress thousands of times, and starting nodus (two interpreters and the
    CLI's imports) costs about 30 ms of CPU each time, against about 10 ms for this. It uses only
    the standard library, so no ``PYTHONPATH`` can replace it, and writes exactly the line
    ``nodus.milestones.write`` would. Anything else (``--job``, ``--steps``, ``--help``, a value
    it does not recognise, read-only or progress-only mode, no ``$NODUS_PROGRESS``) returns False,
    and the full CLI handles it, with its own messages."""
    path = os.environ.get("NODUS_PROGRESS")
    if not path or any(os.environ.get(k, "").strip().lower() not in ("", "0", "false", "no")
                       for k in ("NODUS_READ_ONLY", "NODUS_PROGRESS_ONLY")):
        return False
    value, opts, rest = None, {}, list(args)
    while rest:
        a = rest.pop(0)
        if a in ("-s", "--step", "-m", "--message") and rest:
            key = "step" if a in ("-s", "--step") else "message"
            if key in opts:
                return False
            opts[key] = rest.pop(0)
        elif a.startswith("-") or value is not None:
            return False
        else:
            value = a
    if value is None or " " in value.strip() or not value.strip():
        return False
    v = value.strip()
    try:
        if v.endswith("%"):
            ev = {"progress": float(v[:-1]) / 100}
        elif "/" in v:
            d, t = v.split("/", 1)
            ev = {"done": float(d), "total": float(t)}
        else:
            ev = {"progress": float(v)}
    except ValueError:
        return False
    import json
    import time

    ev.update({k: opts[k] for k in ("step", "message") if opts.get(k) is not None})
    ev["t"] = round(time.time(), 3)
    try:
        fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
    except OSError:
        return False
    try:
        os.write(fd, (json.dumps(ev, separators=(",", ":")) + "\n").encode())  # one write: no interleaving
    finally:
        os.close(fd)
    return True


def main() -> int:
    if sys.argv[1:2] == ["progress"] and _fast_progress(sys.argv[2:]):
        return 0
    if not sys.flags.isolated and sys.executable:
        try:
            os.execv(sys.executable, [sys.executable, "-I", "-c", _RUN, _user_site(), *sys.argv[1:]])
        except OSError:
            pass  # cannot re-execute: run as we are
    from nodus.cli import main as cli_main

    return cli_main()
