"""`nodus doctor`: read-only environment facts and which isolation tier nodus will use."""

from __future__ import annotations

import glob
import os
import platform
import shutil
import subprocess
import sys

from . import _shim as proc
from . import launch as L
from .util import fs_type, is_network_fs


def _run(*cmd: str) -> str | None:
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=5)
    except (OSError, subprocess.TimeoutExpired):
        return None
    return r.stdout.strip() if r.returncode == 0 else None


def _logind_kill_user_processes() -> str:
    val = None
    files = ["/usr/lib/systemd/logind.conf", "/etc/systemd/logind.conf"]
    files += sorted(glob.glob("/usr/lib/systemd/logind.conf.d/*.conf")) + sorted(glob.glob("/etc/systemd/logind.conf.d/*.conf"))
    for path in files:
        try:
            with open(path) as f:
                for line in f:
                    line = line.strip()
                    if line.startswith("KillUserProcesses="):
                        val = line.split("=", 1)[1].strip()
        except OSError:
            continue
    return val or "not set (default: no)"


def facts(store) -> dict:
    uid = os.getuid()
    rt = L.runtime_dir()
    cg2 = os.path.exists("/sys/fs/cgroup/cgroup.controllers")
    deleg = None
    p = f"/sys/fs/cgroup/user.slice/user-{uid}.slice/user@{uid}.service/cgroup.subtree_control"
    try:
        with open(p) as f:
            deleg = f.read().split()
    except OSError:
        pass
    linger = _run("loginctl", "show-user", str(uid), "-p", "Linger", "--value")
    tier = L.choose_tier(None)
    var_tmp_age = None
    for path in sorted(glob.glob("/usr/lib/tmpfiles.d/*.conf") + glob.glob("/etc/tmpfiles.d/*.conf")):
        try:
            with open(path) as f:
                for line in f:
                    parts = line.split()
                    if len(parts) >= 7 and parts[1] == "/var/tmp":
                        var_tmp_age = parts[6]
        except OSError:
            continue
    return {
        "nodus": {"python": sys.executable, "python_version": platform.python_version()},
        "kernel": platform.release(),
        "systemd_version": L.systemd_version(),
        "cgroup_v2": cg2,
        "user_manager": os.path.exists(os.path.join(rt, "systemd", "private")),
        "xdg_runtime_dir": rt,
        "delegated_controllers": deleg,
        "linger": linger,
        "kill_user_processes": _logind_kill_user_processes(),
        "pidfd": hasattr(os, "pidfd_open"),
        "subreaper": True,
        "boot_id": proc.boot_id(),
        "store": {"home": store.home, "home_fs": fs_type(store.home), "index_dir": store.index_dir,
                  "index_fs": fs_type(store.index_dir), "store_id": store.store_id},
        "var_tmp_age": var_tmp_age,
        "systemd_run": bool(shutil.which("systemd-run")),
        "tier": tier,
    }


def report(f: dict) -> tuple[list[str], int]:
    """Human report and an exit status (0 fine, 1 warnings)."""
    ok, warn, info = "ok  ", "WARN", "    "
    lines, worst = [], 0

    def add(level, text):
        nonlocal worst
        lines.append(f"[{level}] {text}")
        if level == warn:
            worst = 1

    add(info, f"kernel {f['kernel']}, systemd {f['systemd_version'] or 'not found'}, python {f['nodus']['python_version']}")
    if f["tier"] == L.TIER_SYSTEMD:
        add(ok, "tier A (systemd): each job runs in its own user unit -> whole-tree containment, "
                "exact CPU/memory accounting from the cgroup")
        if (f["systemd_version"] or 0) < 250:
            add(warn, "systemd < 250: no ExitType=cgroup, so a crashing supervisor takes its job down with it")
    else:
        why = []
        if not f["cgroup_v2"]:
            why.append("no cgroup v2")
        if not f["user_manager"]:
            why.append(f"no systemd user manager at {f['xdg_runtime_dir']}")
        if not f["systemd_run"]:
            why.append("systemd-run not found")
        add(warn, "tier B (detached supervisor): " + ", ".join(why or ["forced"]) +
            ". Jobs are still supervised and reaped, but descendants that leave the job's session can "
            "only be found while the supervisor lives, and CPU of auto-reaped children is not counted")
    if f["linger"] == "yes":
        add(ok, "linger enabled: jobs survive logout")
    else:
        kup = f["kill_user_processes"]
        if f["tier"] == L.TIER_SYSTEMD:
            add(warn, "linger is off: your systemd user manager (and every tier-A job) stops when your "
                      "last session ends. Ask an admin for `loginctl enable-linger $USER`, or keep a "
                      "tmux/screen session open")
        elif kup.startswith("yes"):
            add(warn, "KillUserProcesses=yes and linger off: detached jobs are killed at logout")
        else:
            add(ok, f"KillUserProcesses={kup}: detached jobs survive logout")
    if f["delegated_controllers"] is not None:
        need = {"cpu", "memory", "pids"}
        missing = need - set(f["delegated_controllers"])
        if missing and f["tier"] == L.TIER_SYSTEMD:
            add(warn, f"controllers not delegated to your user manager: {', '.join(sorted(missing))} "
                      "(limits on those resources will not work; accounting of CPU still does)")
    if not f["pidfd"]:
        add(warn, "no pidfd support (Python < 3.9 or old kernel): PID-reuse protection uses start times only")
    s = f["store"]
    add(info, f"store {s['home']} ({s['home_fs']}), index {s['index_dir']} ({s['index_fs']})")
    if is_network_fs(s["index_dir"]):
        add(warn, "the index is on a network filesystem: SQLite WAL is unsafe there; set NODUS_INDEX_DIR to local disk")
    if s["index_dir"].startswith("/var/tmp") and f["var_tmp_age"] not in (None, "-"):
        add(warn, f"/var/tmp is cleaned after {f['var_tmp_age']}: the index may vanish (run `nodus reindex`)")
    return lines, worst
