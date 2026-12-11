"""Starting an attempt: Tier A (``systemd-run --user``) or Tier B (detached shim).

The write-ahead order matters: ``intent.json`` is on disk *before* anything is started, so a
crash at any point leaves an attempt the reconciler can judge, and attempt numbers (claimed
with mkdir) are never reused, so the same attempt can never be launched twice.
"""

from __future__ import annotations

import functools
import os
import re
import shutil
import subprocess
import sys
import time

from . import __version__
from . import _shim as proc
from .util import read_json, write_json_atomic

SHIM_PATH = os.path.abspath(proc.__file__)
PKG_PARENT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

TIER_SYSTEMD = "systemd"
TIER_DETACHED = "detached"


def runtime_dir() -> str:
    return os.environ.get("XDG_RUNTIME_DIR") or f"/run/user/{os.getuid()}"


@functools.lru_cache(maxsize=1)
def systemd_version() -> int | None:
    try:
        out = subprocess.run(["systemctl", "--version"], capture_output=True, text=True, timeout=5).stdout
    except (OSError, subprocess.TimeoutExpired):
        return None
    m = re.match(r"systemd (\d+)", out)
    return int(m.group(1)) if m else None


@functools.lru_cache(maxsize=1)
def systemd_available() -> bool:
    """Tier A needs cgroup v2, systemd-run and a reachable user manager."""
    if not os.path.exists("/sys/fs/cgroup/cgroup.controllers"):
        return False
    if not shutil.which("systemd-run"):
        return False
    return os.path.exists(os.path.join(runtime_dir(), "systemd", "private"))


def inside_service_unit() -> bool:
    cg = proc.own_cgroup() or ""
    leaf = cg.rstrip("/").rsplit("/", 1)[-1]
    return leaf.endswith(".service") and not leaf.startswith("user@")


def choose_tier(pref: str | None) -> str:
    pref = pref or os.environ.get("NODUS_TIER") or "auto"
    if pref == TIER_DETACHED:
        return TIER_DETACHED
    if pref == TIER_SYSTEMD:
        if not systemd_available():
            raise RuntimeError("tier 'systemd' requested but no systemd user manager is reachable (see `nodus doctor`)")
        return TIER_SYSTEMD
    return TIER_SYSTEMD if systemd_available() else TIER_DETACHED


def tick_command(home: str) -> list[str]:
    """Command the shim runs (detached) after a job ends, to admit jobs that became ready."""
    code = (
        "import sys;sys.path.insert(0,sys.argv[1]);from nodus.cli import main;"
        "sys.exit(main(['--home',sys.argv[2],'tick','--quiet']))"
    )
    return [sys.executable, "-I", "-c", code, PKG_PARENT, home]


def _systemd_cmd(unit: str, adir: str, grace: float, spec: dict) -> list[str]:
    v = systemd_version() or 0
    props = ["KillMode=mixed", "OOMPolicy=continue", f"TimeoutStopSec={int(grace) + 15}"]
    lim = spec.get("limits") or {}
    if "memory_max" in lim:  # the whole tree, swap included: a job at its limit must not swap instead
        props += [f"MemoryMax={lim['memory_max']}", "MemorySwapMax=0"]
    if "cpus" in lim:
        props.append(f"CPUQuota={round(lim['cpus'] * 100)}%")
    if "pin_cpus" in lim:
        props.append("CPUAffinity=" + " ".join(map(str, lim["pin_cpus"])))
    if v >= 250:
        props.append("ExitType=cgroup")  # the job survives a dying shim (running_unsupervised)
    if v >= 246:
        props.append("TimeoutStopFailureMode=kill")  # default would SIGABRT + dump core
    # --collect: unload the unit when it ends, even failed (exec failure, a dying shim), so it never
    # leaves the user manager "degraded". Nothing reads a finished unit: unit_active only asks
    # whether it still runs, and the outcome comes from the attempt's files.
    cmd = ["systemd-run", "--user", "--quiet", f"--unit={unit}", "--service-type=exec", "--collect",
           "--slice=nodus.slice", f"--description=nodus job {spec['id']}: {spec.get('name') or ''}".rstrip(": ")]
    for p in props:
        cmd += ["-p", p]
    return cmd + ["--", sys.executable, "-I", SHIM_PATH, adir]


def launch(store, job_id: int, spec: dict | None = None, env: dict | None = None,
           alloc: tuple[dict, dict] | None = None, observe: dict | None = None) -> int:
    """Create and start a new attempt of *job_id*. Returns the attempt number.

    *alloc*: (resource allocation record, environment variables it implies), from admission.
    intent.json records why the attempt exists (submit or rerun) and whose environment it got.

    *observe*: start a watcher of that existing process instead of running anything (nodus adopt)."""
    spec = spec or store.spec(job_id)
    jdir = store.job_dir(job_id)
    env_path = os.path.join(jdir, "env.json")
    req = store.pending_rerun(job_id)  # must be read before the new attempt exists
    origin = "rerun" if req is not None else "submit"
    source = "given by the caller"
    if env is None:
        env = read_json(env_path)
        source = req.get("env_source", "rerun requester") if req is not None else "submission"
    if env is None and spec.get("parent") is not None:  # tasks of a flow share the flow's env
        env = read_json(os.path.join(store.job_dir(spec["parent"]), "env.json"))
        source = "submission (the flow's)"
    if env is None:
        env = dict(os.environ)
        source = "launcher (no stored environment)"
    env = {**env, **{k: str(v) for k, v in (spec.get("env_overrides") or {}).items()}}
    if alloc:
        env.update(alloc[1])
    tier = choose_tier(spec.get("tier"))
    n, adir = store.new_attempt(job_id)
    adopt = observe
    if adopt:  # the watcher needs no environment, and the observed process already has its own
        env, origin, source = {}, "observe", "none (watcher of an observed process)"
    # always this attempt's own, never inherited from a job that submitted this one
    env = {**env, "NODUS_JOB": str(job_id), "NODUS_ATTEMPT": str(n),
           "NODUS_PROGRESS": os.path.join(adir, "progress.jsonl")}
    unit = store.unit_name(job_id, n) if tier == TIER_SYSTEMD else None
    grace = float(spec.get("grace", 30))

    write_json_atomic(os.path.join(adir, "intent.json"), {
        "t": time.time(), "boot_id": proc.boot_id(), "tier": tier, "unit": unit, "attempt": n,
        "nodus_version": __version__,
        "origin": origin, "env_source": source, **({"observed": {k: adopt.get(k) for k in (
            "pid", "starttime", "boot_id", "hostname", "started_at")}} if adopt else {}), **({"rerun_requested_at": req["t"]} if req else {}),
        **({"alloc": alloc[0]} if alloc else {}),
    })
    write_json_atomic(os.path.join(adir, "launch.json"), {
        "argv": spec["argv"], "cwd": spec.get("cwd"), "grace": grace,
        "time_limit": spec.get("time_limit"), "allow_daemons": spec.get("allow_daemons", False),
        "tier": tier, "log": "output.log",
        "on_exit": None if adopt else tick_command(store.home),  # observation never admits anything
        **({"limits": spec["limits"]} if spec.get("limits") and not adopt else {}),
        **({"adopt": adopt} if adopt else {}),
    })
    if not adopt:
        write_json_atomic(os.path.join(adir, "env.json"), env, mode=0o600)
    try:
        os.unlink(env_path)  # the attempt now owns the environment
    except FileNotFoundError:
        pass

    try:
        need = [k for k in ("memory_max", "cpus") if k in (spec.get("limits") or {})]
        if need and tier != TIER_SYSTEMD and not adopt:  # it ran on systemd when submitted; not now
            raise RuntimeError(" and ".join("--" + k.replace("_", "-") for k in need) + " need the systemd tier, "
                               "which is not available now (nodus doctor)")
        if tier == TIER_SYSTEMD:
            child_env = dict(os.environ)
            child_env.setdefault("XDG_RUNTIME_DIR", runtime_dir())
            r = subprocess.run(_systemd_cmd(unit, adir, grace, spec), capture_output=True, text=True,
                               timeout=60, env=child_env, stdin=subprocess.DEVNULL)
            if r.returncode != 0:
                raise RuntimeError((r.stderr or r.stdout).strip() or f"systemd-run exited {r.returncode}")
        else:
            cmd = [sys.executable, "-I", SHIM_PATH, adir]
            if inside_service_unit() and systemd_available():
                # We run inside a systemd service (a scheduled tick, a tick spawned by a tier-A job,
                # a shell started by a service...). Anything we fork stays in that unit's cgroup and
                # is killed when the unit stops, so give the supervisor a scope of its own.
                cmd = ["systemd-run", "--user", "--scope", "--quiet", f"--unit={store.unit_name(job_id, n)[:-8]}.scope",
                       "--slice=nodus.slice", "--collect", "--", *cmd]
            p = subprocess.Popen(cmd, cwd="/", start_new_session=True,
                                 stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                 stderr=subprocess.DEVNULL, close_fds=True)
            write_json_atomic(os.path.join(adir, "launcher.json"),
                              {"shim_pid": p.pid, "shim_starttime": proc.starttime(p.pid)})
            p.returncode = 0  # never waited for here: it outlives us by design; silence Popen
    except Exception as e:  # noqa: BLE001 - recorded as evidence, never swallowed silently
        write_json_atomic(os.path.join(adir, "launch_error.json"), {"t": time.time(), "error": str(e)})
        try:
            os.unlink(os.path.join(adir, "env.json"))
        except FileNotFoundError:
            pass
    return n
