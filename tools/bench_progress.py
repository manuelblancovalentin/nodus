#!/usr/bin/env python3
"""Cost of reporting progress from a job, by mechanism, and what the record costs its readers.

Runs only synthetic work in a temporary folder: nothing is submitted to a store. Each mechanism
appends to a scratch file through $NODUS_PROGRESS, exactly as inside a nodus job.

    python3 tools/bench_progress.py [--nodus PATH] [--n N] [--json]

--nodus is the `nodus` command to measure (default: the one beside this Python, else on PATH).
Reported per update: CPU seconds (user + system, the writer's and its children's) and wall time.
"""

from __future__ import annotations

import argparse
import json
import os
import resource
import shutil
import subprocess
import sys
import tempfile
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _children_cpu() -> float:
    r = resource.getrusage(resource.RUSAGE_CHILDREN)
    return r.ru_utime + r.ru_stime


def _run(cmd: list[str], env: dict, n: int) -> dict:
    """Run *cmd* (which itself performs *n* updates) once; CPU and wall per update."""
    c0, w0 = _children_cpu(), time.perf_counter()
    subprocess.run(cmd, env=env, check=True, stdout=subprocess.DEVNULL)
    return {"cpu_s": (_children_cpu() - c0) / n, "wall_s": (time.perf_counter() - w0) / n, "updates": n}


def bench(nodus: str | None, n: int) -> dict:
    d = tempfile.mkdtemp(prefix="nodus-bench-progress-")
    try:
        path = os.path.join(d, "progress.jsonl")
        env = dict(os.environ, NODUS_PROGRESS=path, PYTHONPATH=os.path.join(ROOT, "src"))
        env.pop("NODUS_READ_ONLY", None)
        env.pop("NODUS_PROGRESS_ONLY", None)
        out: dict = {"python": sys.version.split()[0], "nodus": nodus, "results": {}}
        res = out["results"]
        k = max(5, min(n // 100, 40))  # process launches are slow: fewer of them
        if nodus:
            res["cli: nodus progress (one process per update)"] = _run(
                ["bash", "-c", f'for i in $(seq {k}); do "$0" progress "$i/{k}"; done', nodus], env, k)
        res["cli without the launcher: python -I -m nodus.cli progress"] = _run(
            ["bash", "-c", f'for i in $(seq {k}); do "$0" -I -m nodus.cli progress "$i/{k}"; done', sys.executable],
            dict(env, PYTHONPATH=""), k) if nodus is None else _run(
            ["bash", "-c", f'for i in $(seq {k}); do "$0" -I -m nodus.cli progress "$i/{k}"; done',
             _python_of(nodus)], env, k)
        py = _python_of(nodus) if nodus else sys.executable
        res["python: nodus.progress() in the job's process"] = _run(
            [py, "-c", f"import nodus\nfor i in range({n}): nodus.progress(i + 1, {n})"], env, n)
        res["python: import nodus + one nodus.progress() (startup)"] = _run(
            [py, "-c", "import nodus; nodus.progress(1, 2)"], env, 1)
        res["python: plain append of one line, no nodus"] = _run(
            [py, "-c", "import os, time\np = os.environ['NODUS_PROGRESS']\n"
                       f"for i in range({n}):\n"
                       "    with open(p, 'a') as f: f.write('{\"done\": %d, \"total\": %d, \"t\": %.3f}\\n'"
                       f" % (i + 1, {n}, time.time()))"], env, n)
        res["shell: printf DONE/TOTAL >> $NODUS_PROGRESS"] = _run(
            ["bash", "-c", f'for i in $(seq {n}); do printf "%s/%s\\n" "$i" {n} >> "$NODUS_PROGRESS"; done'], env, n)
        # what a long, high-frequency record costs the commands that re-read it whole
        big = os.path.join(d, "big.jsonl")
        with open(big, "w") as f:
            for i in range(100_000):
                f.write('{"done":%d,"total":100000,"t":%.3f}\n' % (i + 1, 1.8e9 + i))
        sys.path.insert(0, os.path.join(ROOT, "src"))
        from nodus import milestones as MS

        t0 = time.process_time()
        MS.Reader().read(big)
        full = time.process_time() - t0
        r = MS.Reader()
        r.read(big)
        with open(big, "a") as f:
            f.write('{"done":1,"total":2}\n')
        t0 = time.process_time()
        r.read(big)
        out["reader"] = {"lines": 100_000, "bytes": os.path.getsize(big), "full_read_cpu_s": full,
                         "incremental_read_cpu_s": time.process_time() - t0}
        return out
    finally:
        shutil.rmtree(d, ignore_errors=True)


def _python_of(nodus: str) -> str:
    """The interpreter a console script runs (its shebang), to measure the same installation."""
    with open(os.path.realpath(nodus), "rb") as f:
        first = f.readline().decode(errors="replace").strip()
    if first.startswith("#!") and "python" in first:
        return first[2:].split()[0]
    return sys.executable


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--nodus", help="the nodus command to measure")
    ap.add_argument("--n", type=int, default=2000, help="updates for the in-process mechanisms")
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args(argv)
    nodus = a.nodus or shutil.which("nodus", path=os.path.dirname(sys.executable)) or shutil.which("nodus")
    out = bench(nodus, a.n)
    if a.json:
        print(json.dumps(out, indent=1))
        return 0
    print(f"python {out['python']}, nodus {out['nodus']}")
    print(f"{'mechanism':<58} {'CPU/update':>12} {'wall/update':>12}")
    for k, v in out["results"].items():
        print(f"{k:<58} {v['cpu_s'] * 1e3:>9.3f} ms {v['wall_s'] * 1e3:>9.3f} ms")
    r = out["reader"]
    print(f"\nreading a {r['lines']:,}-line record ({r['bytes'] / 1e6:.1f} MB): whole {r['full_read_cpu_s'] * 1e3:.0f} ms "
          f"CPU (ls, show, blinded each time); incremental {r['incremental_read_cpu_s'] * 1e3:.2f} ms (the panel)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
