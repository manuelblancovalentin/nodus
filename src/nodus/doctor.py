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



def pidfd_support() -> str | None:
    """None when pidfds work here; otherwise why not, naming the real cause."""
    import errno

    if not hasattr(os, "pidfd_open"):
        return (f"this Python ({sys.executable}, {platform.python_version()}) was built without "
                "os.pidfd_open, as some standalone builds are; another build would have it")
    try:
        os.close(os.pidfd_open(os.getpid()))
    except OSError as e:
        if e.errno == errno.ENOSYS:
            return f"the kernel ({platform.release()}) has no pidfd_open (it needs Linux 5.3 or later)"
        return f"pidfd_open is refused here ({errno.errorcode.get(e.errno, e.errno)}: a sandbox or seccomp policy)"
    return None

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


def executables() -> list[dict]:
    """Every `nodus` on PATH, in PATH order, and whether it is this installation."""
    here = os.path.abspath(sys.executable)  # not realpath: venvs symlink the same base interpreter
    out, seen = [], set()
    for d in os.environ.get("PATH", "").split(os.pathsep):
        p = os.path.join(d or ".", "nodus")
        if p in seen or not (os.path.isfile(p) and os.access(p, os.X_OK)):
            continue
        seen.add(p)
        shebang = ""
        try:
            with open(p, "rb") as f:
                first = f.readline(512)
            if first.startswith(b"#!"):
                shebang = first[2:].decode(errors="replace").strip().split()[0]
        except OSError:
            pass
        out.append({"path": p, "interpreter": shebang or None,
                    "this": bool(shebang) and os.path.abspath(shebang) == here})
    return out


def legacy_data() -> str | None:
    """nodus 0.1.x kept its database and logs in ~/.nodus; 0.2 never reads or changes it."""
    p = os.path.expanduser("~/.nodus")
    return p if os.path.isdir(p) else None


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
    from . import __version__
    from . import states as S
    from .store import SCHEMA

    rows = store.db.execute("SELECT state, COUNT(*) n FROM jobs WHERE archived=0 GROUP BY state").fetchall()
    counts = {r["state"]: r["n"] for r in rows}
    active = {k: v for k, v in counts.items() if k in S.LAUNCHED or k == S.WAITING}
    return {
        "nodus": {"version": __version__, "python": sys.executable, "python_version": platform.python_version(),
                  "package": os.path.dirname(os.path.abspath(__file__)), "executables": executables(),
                  "legacy_data": legacy_data()},
        "kernel": platform.release(),
        "systemd_version": L.systemd_version(),
        "cgroup_v2": cg2,
        "user_manager": os.path.exists(os.path.join(rt, "systemd", "private")),
        "xdg_runtime_dir": rt,
        "delegated_controllers": deleg,
        "linger": linger,
        "kill_user_processes": _logind_kill_user_processes(),
        "pidfd": pidfd_support() is None,
        "pidfd_missing": pidfd_support(),
        "subreaper": True,
        "boot_id": proc.boot_id(),
        "store": {"home": store.home, "home_fs": fs_type(store.home), "index_dir": store.index_dir,
                  "index_fs": fs_type(store.index_dir), "store_id": store.store_id,
                  "schema": store.schema, "schema_supported": SCHEMA, "created_by": store.created_by,
                  "active_jobs": active},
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

    n = f["nodus"]
    add(info, f"nodus {n['version']} from {n['package']} (python {n['python_version']}: {n['python']})")
    exes = n["executables"]
    if not exes:
        add(info, "no `nodus` on PATH (running as a module or from a full path)")
    elif not exes[0]["this"]:
        add(warn, f"the first `nodus` on PATH is {exes[0]['path']} (interpreter {exes[0]['interpreter']}), "
                  "not this installation: check which one you run (`type -a nodus`)")
    if len(exes) > 1:
        add(info, "several `nodus` on PATH: " + ", ".join(e["path"] + (" (this)" if e["this"] else "") for e in exes))
    if n["legacy_data"]:
        add(info, f"{n['legacy_data']} holds data of legacy nodus 0.1.x; this version never reads or changes it")
    add(info, f"kernel {f['kernel']}, systemd {f['systemd_version'] or 'not found'}")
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
                      "last session ends. Run `loginctl enable-linger` (systemd's default policy lets "
                      "you enable it for yourself); if that is refused, ask an administrator")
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
    deleg = set(f["delegated_controllers"] or []) if f["tier"] == L.TIER_SYSTEMD else set()
    can = ["--cpu-limit", "--pin-cpus"] + (["--memory-max"] if "memory" in deleg else []) + \
          (["--cpus"] if "cpu" in deleg else [])
    cannot = [x for x in ("--memory-max", "--cpus") if x not in can]
    add(info, f"submit limits enforced here: {', '.join(can)}"
        + (f"; not {', '.join(cannot)} (they need the systemd tier and its "
           f"{' and '.join(c for c, o in (('memory', '--memory-max'), ('cpu', '--cpus')) if o in cannot)} controller)"
           if cannot else ""))
    if not f["pidfd"]:  # nodus works without it: not a warning
        add(info, f"no pidfd: {f['pidfd_missing']}. nodus works without it: signals are checked against "
                  "start times, and watchers poll for a process's exit instead of being woken")
    s = f["store"]
    add(info, f"store {s['home']} ({s['home_fs']}), index {s['index_dir']} ({s['index_fs']})")
    add(info, f"store schema {s['schema']} (this nodus reads up to {s['schema_supported']}), "
              f"created by {s['created_by'] or 'nodus 0.2.0a1 or earlier'}")
    if s["active_jobs"]:
        add(info, "active jobs: " + ", ".join(f"{v} {k}" for k, v in sorted(s["active_jobs"].items())) +
            ". Don't upgrade or remove this installation in place until they finish (docs/install.md)")
    if is_network_fs(s["index_dir"]):
        add(warn, "the index is on a network filesystem: SQLite WAL is unsafe there; set NODUS_INDEX_DIR to local disk")
    if s["index_dir"].startswith("/var/tmp") and f["var_tmp_age"] not in (None, "-"):
        add(warn, f"/var/tmp is cleaned after {f['var_tmp_age']}: the index may vanish (run `nodus reindex`)")
    return lines, worst
