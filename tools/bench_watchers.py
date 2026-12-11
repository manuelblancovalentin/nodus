#!/usr/bin/env python3
"""Cost of passive observation: one watcher per observed process, at 1 to 100 observations.

Everything is synthetic and private to the run: a temporary store, and target processes this
script starts itself (``sleep``, or chains of shells ending in ``sleep``), killed at the end. It
measures the nodus of the interpreter that runs it, so the same script compares versions:

    /path/to/venv-0.2.0a3/bin/python tools/bench_watchers.py --counts 1 10 --json > a3.json
    python tools/bench_watchers.py --counts 1 10 --json > new.json

For each configuration (count of observations x tree shape) it reports, per watcher:
- initialization: CPU in the first seconds (interpreter start, registration, first sample);
- steady state: CPU as % of one core, wakeups (context switches) per second, read/write system
  calls per second, bytes written per second, measured over --window seconds after settling;
- memory: RSS and PSS (proportional: shared pages split among the processes using them);
- storage: bytes the store grew by during the window.

``--profile`` instead runs one watcher's sampling in this process under cProfile.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time

CLK = os.sysconf("SC_CLK_TCK")
CHAIN = """d=$1
if [ "$d" -gt 0 ]; then sh "$0" $((d - 1)); else exec sleep 3600; fi
"""


def _stat(pid: int) -> dict | None:
    try:
        with open(f"/proc/{pid}/stat") as f:
            rest = f.read().rsplit(")", 1)[1].split()
        out = {"cpu_s": (int(rest[11]) + int(rest[12])) / CLK}
        with open(f"/proc/{pid}/status") as f:
            for line in f:
                k, _, v = line.partition(":")
                if k in ("VmRSS", "voluntary_ctxt_switches", "nonvoluntary_ctxt_switches"):
                    out[k] = int(v.split()[0])
        with open(f"/proc/{pid}/io") as f:
            for line in f:
                k, _, v = line.partition(":")
                if k in ("syscr", "syscw", "write_bytes", "rchar"):
                    out[k] = int(v)
        try:
            with open(f"/proc/{pid}/smaps_rollup") as f:
                for line in f:
                    if line.startswith("Pss:"):
                        out["pss_kb"] = int(line.split()[1])
        except OSError:
            pass
        return out
    except (OSError, IndexError, ValueError):
        return None


def _size(path: str) -> int:
    n = 0
    for d, _, files in os.walk(path):
        for f in files:
            try:
                n += os.lstat(os.path.join(d, f)).st_size
            except OSError:
                pass
    return n


def _spawn(work: str, shape: str, depth: int) -> subprocess.Popen:
    cmd = ["sleep", "3600"] if shape == "shallow" else ["sh", os.path.join(work, "chain.sh"), str(depth)]
    return subprocess.Popen(cmd, cwd=work, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                            stderr=subprocess.DEVNULL, start_new_session=True)


def run_config(count: int, shape: str, depth: int, window: float, init_s: float, tier: str) -> dict:
    from nodus import _shim as proc
    from nodus import api
    from nodus.adoption import adopt
    from nodus.store import Store

    base = tempfile.mkdtemp(prefix="nodus-bench-watch-")
    home, work = os.path.join(base, "store"), os.path.join(base, "work")
    os.makedirs(work)
    with open(os.path.join(work, "chain.sh"), "w") as f:
        f.write(CHAIN)
    os.environ["NODUS_HOME"] = home
    store = Store(home)
    targets, jobs = [], []
    try:
        for _ in range(count):
            targets.append(_spawn(work, shape, depth))
        time.sleep(0.5 + 0.02 * count * (depth if shape == "deep" else 1))  # let the chains build
        t_reg = time.perf_counter()
        for p in targets:
            jobs.append(adopt(store, p.pid, project="bench", tier=tier))
        reg_s = (time.perf_counter() - t_reg) / count
        watchers = []
        for j in jobs:
            sh = json.load(open(os.path.join(store.attempt_dir(j, 1), "shim.json")))
            watchers.append(sh["shim"]["pid"])
        time.sleep(init_s)
        s0 = {w: _stat(w) for w in watchers}
        size0, t0 = _size(home), time.monotonic()
        time.sleep(window)
        s1 = {w: _stat(w) for w in watchers}
        dt, size1 = time.monotonic() - t0, _size(home)
        ok = [w for w in watchers if s0[w] and s1[w]]

        def per(key, rate=True):
            vals = [(s1[w].get(key, 0) - s0[w].get(key, 0)) / (dt if rate else 1) for w in ok]
            return sum(vals) / len(vals) if vals else None

        nprocs = sum(1 for n in os.listdir("/proc") if n.isdigit())
        res = {
            "count": count, "shape": shape, "depth": depth if shape == "deep" else 0, "tier": tier,
            "machine_processes": nprocs, "watchers_measured": len(ok),
            "register_s_per_observation": round(reg_s, 4),
            "init_cpu_s_per_watcher": round(sum(s0[w]["cpu_s"] for w in ok) / len(ok), 4) if ok else None,
            "steady_cpu_pct_per_watcher": round(100 * per("cpu_s"), 3),
            "steady_cpu_pct_total": round(100 * per("cpu_s") * len(ok), 2),
            "wakeups_per_s_per_watcher": round(per("voluntary_ctxt_switches") + per("nonvoluntary_ctxt_switches"), 2),
            "read_syscalls_per_s_per_watcher": round(per("syscr"), 1),
            "write_syscalls_per_s_per_watcher": round(per("syscw"), 2),
            "bytes_read_per_s_per_watcher": round(per("rchar")),
            "disk_bytes_written_per_s_per_watcher": round(per("write_bytes")),
            "rss_kb_per_watcher": round(sum(s1[w]["VmRSS"] for w in ok) / len(ok)) if ok else None,
            "pss_kb_per_watcher": round(sum(s1[w].get("pss_kb", 0) for w in ok) / len(ok)) if ok else None,
            "store_growth_bytes_per_hour": round((size1 - size0) / dt * 3600),
            "store_bytes": size1,
        }
        api.unobserve(jobs, store)
        return res
    finally:
        for p in targets:  # only what this run started, with their descendants
            for d, st in proc.descendants(p.pid):
                proc.signal_verified(d, st, signal.SIGKILL)
            try:
                p.kill()
                p.wait(5)
            except (OSError, subprocess.TimeoutExpired):
                pass
        for j in jobs:
            try:
                sh = json.load(open(os.path.join(store.attempt_dir(j, 1), "shim.json")))
                proc.signal_verified(sh["shim"]["pid"], sh["shim"]["starttime"], signal.SIGTERM)
            except (OSError, ValueError, KeyError):
                pass
        shutil.rmtree(base, ignore_errors=True)


def profile(shape: str, depth: int, samples: int) -> None:
    import cProfile
    import pstats

    from nodus import _shim as S

    work = tempfile.mkdtemp(prefix="nodus-bench-prof-")
    with open(os.path.join(work, "chain.sh"), "w") as f:
        f.write(CHAIN)
    p = _spawn(work, shape, depth)
    time.sleep(1)
    adir = os.path.join(work, "store", "jobs", "1", "attempts", "1")
    os.makedirs(adir)
    w = S.Watcher(adir, {"adopt": {"pid": p.pid, "starttime": S.starttime(p.pid)}})
    pr = cProfile.Profile()
    t0 = time.process_time()
    pr.enable()
    for _ in range(samples):
        w._sample(force=True)
    pr.disable()
    per = (time.process_time() - t0) / samples
    print(f"one sample: {per * 1e3:.2f} ms CPU, {len(w._tree())} processes in the tree, "
          f"{sum(1 for n in os.listdir('/proc') if n.isdigit())} on the machine")
    pstats.Stats(pr).sort_stats("cumulative").print_stats(12)
    for d, st in S.descendants(p.pid):
        S.signal_verified(d, st, signal.SIGKILL)
    p.kill()
    shutil.rmtree(work, ignore_errors=True)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--counts", type=int, nargs="+", default=[1, 10, 20, 50, 100])
    ap.add_argument("--shapes", nargs="+", default=["shallow", "deep"], choices=["shallow", "deep"])
    ap.add_argument("--depth", type=int, default=10, help="processes in a deep chain")
    ap.add_argument("--window", type=float, default=30.0, help="steady-state seconds")
    ap.add_argument("--init", type=float, default=5.0, help="seconds counted as initialization")
    ap.add_argument("--tier", default="detached", choices=["detached", "systemd"])
    ap.add_argument("--background", type=int, default=0,
                    help="idle processes to add first, to stand for a busy shared server's other processes")
    ap.add_argument("--profile", action="store_true", help="profile one watcher's sampling instead")
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args(argv)
    if a.profile:
        for shape in a.shapes:
            profile(shape, a.depth, 50)
        return 0
    import nodus

    out = {"nodus": nodus.__version__, "python": sys.version.split()[0], "cpus": os.cpu_count(),
           "background": a.background, "results": []}
    bg = [subprocess.Popen(["sleep", "3600"], stdin=subprocess.DEVNULL, start_new_session=True)
          for _ in range(a.background)]
    try:
        for shape in a.shapes:
            for n in a.counts:
                r = run_config(n, shape, a.depth, a.window, a.init, a.tier)
                out["results"].append(r)
                if not a.json:
                    print(json.dumps(r), flush=True)
    finally:
        for p in bg:
            p.kill()
            p.wait()
    if a.json:
        print(json.dumps(out, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
