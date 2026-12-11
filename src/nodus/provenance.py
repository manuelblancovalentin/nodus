"""What exactly ran: captured automatically at submit time and stored in spec.json.

Environment *values* are only recorded for an allow-list of reproducibility-relevant
variables; for everything else only the variable names are kept, so secrets never land in
the ledger (the full environment lives in a 0600 file only until the job starts).
"""

from __future__ import annotations

import getpass
import hashlib
import os
import platform
import shutil
import socket
import subprocess
import sys

ENV_ALLOW = (
    "PATH", "VIRTUAL_ENV", "CONDA_PREFIX", "CONDA_DEFAULT_ENV", "PYTHONPATH", "PYTHONHASHSEED",
    "LD_LIBRARY_PATH", "CUDA_VISIBLE_DEVICES", "OMP_NUM_THREADS", "MKL_NUM_THREADS",
    "OPENBLAS_NUM_THREADS", "SLURM_JOB_ID", "LANG", "LC_ALL", "TZ", "LOADEDMODULES",
)

# Variables that say which software environment is active: a rerun from a shell where they differ
# runs with other tools than the submission did (the job may still succeed, with the wrong ones).
ENV_ACTIVE = ("VIRTUAL_ENV", "CONDA_PREFIX", "LOADEDMODULES")


def env_differences(spec: dict, env: dict) -> list[str]:
    """How *env* differs from the job's submission in the variables of ENV_ACTIVE.

    A job submitted before LOADEDMODULES was recorded keeps only its name: then only "set, now
    unset" can be told."""
    sub = spec.get("provenance") or {}
    vals, names = sub.get("env") or {}, set(sub.get("env_names") or [])
    out = []
    for k in ENV_ACTIVE:
        now = env.get(k)
        if k in vals:
            if vals[k] != now:
                out.append(f"{k} was {vals[k]!r} at submission, now {'unset' if now is None else repr(now)}")
        elif k in names:
            if now is None:
                out.append(f"{k} was set at submission, now unset")
        elif now is not None:
            out.append(f"{k} was unset at submission, now {now!r}")
    return out


def _git(cwd: str, *args: str) -> str | None:
    try:
        r = subprocess.run(["git", "-C", cwd, *args], capture_output=True, text=True, timeout=5)
    except (OSError, subprocess.TimeoutExpired):
        return None
    return r.stdout.strip() if r.returncode == 0 else None


def git_info(cwd: str) -> dict | None:
    if not shutil.which("git"):
        return None
    top = _git(cwd, "rev-parse", "--show-toplevel")
    if not top:
        return None
    info = {"root": top, "commit": _git(cwd, "rev-parse", "HEAD"),
            "branch": _git(cwd, "rev-parse", "--abbrev-ref", "HEAD")}
    status = _git(cwd, "status", "--porcelain", "--untracked-files=no")
    info["dirty"] = bool(status)
    if status:
        diff = _git(cwd, "diff", "HEAD") or ""
        info["diff_sha256"] = hashlib.sha256(diff.encode()).hexdigest()[:16]
    return info


def capture(argv: list[str], cwd: str, env: dict, git_cache: dict | None = None) -> dict:
    from . import __version__

    exe = argv[0] if argv else None
    resolved = shutil.which(exe, path=env.get("PATH")) if exe and "/" not in exe else exe
    if git_cache is not None and cwd in git_cache:
        g = git_cache[cwd]
    else:
        g = git_info(cwd)
        if git_cache is not None:
            git_cache[cwd] = g
    return {
        "user": getpass.getuser(),
        "host": socket.gethostname(),
        "submitted_from": {"python": sys.executable, "nodus": __version__},
        "platform": platform.platform(),
        "executable": resolved,
        "git": g,
        "env": {k: env[k] for k in ENV_ALLOW if k in env},
        "env_names": sorted(k for k in env if k not in ENV_ALLOW),
        "tty": os.isatty(0),
    }


def requester() -> dict:
    """Who asks for something now (a rerun): user, host, directory, time zone of the request."""
    try:
        cwd = os.getcwd()
    except OSError:
        cwd = None
    return {"user": getpass.getuser(), "host": socket.gethostname(), "cwd": cwd, "pid": os.getpid()}
