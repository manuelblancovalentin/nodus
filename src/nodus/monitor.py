"""Live process data for running jobs: process trees, CPU and memory. Read-only, stdlib only.

* Tier A (systemd): the job's cgroup is the truth: ``cgroup.procs`` lists every process,
  ``cpu.stat`` and ``memory.current`` give totals that include already-exited children.
* Tier B (detached): the shim and its descendants (it is a subreaper, so orphans stay
  beneath it); if the shim is gone, the job's session.
"""

from __future__ import annotations

import os
import time

from . import _shim as proc
from .util import read_json

CLK_TCK = os.sysconf("SC_CLK_TCK")
PAGE = os.sysconf("SC_PAGE_SIZE")


def read_proc(pid: int) -> dict | None:
    try:
        with open(f"/proc/{pid}/stat", "rb") as f:
            data = f.read()
    except OSError:
        return None
    comm = data[data.find(b"(") + 1: data.rfind(b")")].decode(errors="replace")
    rest = data[data.rfind(b")") + 2:].split()
    try:
        info = {
            "pid": pid, "state": rest[0].decode(), "ppid": int(rest[1]), "sid": int(rest[3]),
            "cpu_s": (int(rest[11]) + int(rest[12])) / CLK_TCK, "starttime": int(rest[19]),
            "rss_bytes": int(rest[21]) * PAGE, "comm": comm,
        }
    except (IndexError, ValueError):
        return None
    try:
        with open(f"/proc/{pid}/cmdline", "rb") as f:
            args = [a.decode(errors="replace") for a in f.read().split(b"\0") if a]
        info["cmd"] = " ".join(args) if args else f"[{comm}]"
    except OSError:
        info["cmd"] = f"[{comm}]"
    return info


def _attempt_records(store, jid: int):
    atts = store.attempts(jid)
    if not atts:
        return None, None, None
    adir = store.attempt_dir(jid, atts[-1])
    return adir, read_json(os.path.join(adir, "intent.json")) or {}, read_json(os.path.join(adir, "shim.json"))


def _cgroup_pids(cg: str) -> list[int]:
    pids: list[int] = []
    base = "/sys/fs/cgroup" + cg
    for root, _dirs, files in os.walk(base):
        if "cgroup.procs" in files:
            try:
                with open(os.path.join(root, "cgroup.procs")) as f:
                    pids += [int(x) for x in f.read().split()]
            except OSError:
                pass
    return pids


def job_processes(store, jid: int) -> list[dict]:
    """Live processes of a job's latest attempt, parents before children, with 'depth' and
    'role' ('supervisor', 'job' or 'child'). Empty if nothing is running."""
    adir, intent, shim = _attempt_records(store, jid)
    if not shim:
        return []
    shim_pid = shim["shim"]["pid"]
    job_pid = shim["job"]["pid"]
    pids: list[int] = []
    if shim.get("adopted"):  # observed: the process and what it started (shown, never owned)
        if proc.is_alive(job_pid, shim["job"].get("starttime")):
            pids = [job_pid] + [p for p, _ in proc.descendants(job_pid)]
    elif intent.get("tier") == "systemd" and shim.get("cgroup"):
        pids = _cgroup_pids(shim["cgroup"])
    else:
        if proc.is_alive(shim_pid, shim["shim"].get("starttime")):
            pids = [shim_pid] + [p for p, _ in proc.descendants(shim_pid)]
        else:  # unsupervised: the job's session
            for name in os.listdir("/proc"):
                if name.isdigit():
                    st = proc.proc_stat(int(name))
                    if st and st[2] == job_pid and st[3] >= (shim["job"].get("starttime") or 0):
                        pids.append(int(name))
    infos = {}
    for p in pids:
        i = read_proc(p)
        if i and i["state"] not in ("Z", "X"):
            if p == shim_pid and i["starttime"] != shim["shim"].get("starttime"):
                continue
            infos[p] = i
    # order as a tree
    kids: dict[int, list[int]] = {}
    for p, i in infos.items():
        kids.setdefault(i["ppid"] if i["ppid"] in infos else -1, []).append(p)
    out: list[dict] = []

    def walk(p: int, depth: int):
        i = infos[p]
        i["depth"] = depth
        i["role"] = "supervisor" if p == shim_pid else ("job" if p == job_pid else "child")
        out.append(i)
        for c in sorted(kids.get(p, [])):
            walk(c, depth + 1)

    for r in sorted(kids.get(-1, [])):
        walk(r, 0)
    return out


def job_usage(store, jid: int) -> dict | None:
    """Totals for a running job: cpu_s (cumulative), mem_bytes (current), nprocs, source."""
    adir, intent, shim = _attempt_records(store, jid)
    if not shim:
        return None
    if intent.get("tier") == "systemd" and shim.get("cgroup"):
        base = "/sys/fs/cgroup" + shim["cgroup"]
        try:
            with open(base + "/cpu.stat") as f:
                usec = next(int(line.split()[1]) for line in f if line.startswith("usage_usec"))
            with open(base + "/memory.current") as f:
                mem = int(f.read().strip())
            n = len(_cgroup_pids(shim["cgroup"]))
            return {"cpu_s": usec / 1e6, "mem_bytes": mem, "nprocs": n, "source": "cgroup"}
        except (OSError, StopIteration, ValueError):
            pass
    procs = job_processes(store, jid)
    if not procs:
        return None
    return {"cpu_s": sum(p["cpu_s"] for p in procs if p["role"] != "supervisor"),
            "mem_bytes": sum(p["rss_bytes"] for p in procs), "nprocs": len(procs), "source": "proc"}


class RateTracker:
    """CPU% from successive cumulative CPU-second samples, keyed by anything."""

    def __init__(self):
        self.prev: dict = {}

    def rate(self, key, cpu_s: float, now: float | None = None) -> float | None:
        now = time.monotonic() if now is None else now
        old = self.prev.get(key)
        self.prev[key] = (now, cpu_s)
        if not old or now - old[0] <= 0 or cpu_s < old[1]:
            return None
        return 100.0 * (cpu_s - old[1]) / (now - old[0])

    def forget_except(self, keys) -> None:
        keys = set(keys)
        for k in list(self.prev):
            if k not in keys:
                del self.prev[k]


def fmt_bytes(n: float | None) -> str:
    if n is None:
        return "-"
    for unit in ("B", "K", "M", "G", "T"):
        if n < 1024 or unit == "T":
            return f"{n:.0f}{unit}" if unit in ("B", "K") else f"{n:.1f}{unit}"
        n /= 1024
    return f"{n:.1f}T"
