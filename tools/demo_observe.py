"""A synthetic demonstration of passive observation, in a throw-away store.

    python tools/demo_observe.py

It starts its own disposable processes (a parent shell whose child fails after the parent exits
0, and a capped job that resumes under a new PID), observes them, and prints what nodus shows.
It enables local notifications in the temporary store only. At the end it kills what it started
(verified by start time) and deletes the store. It never touches any other store or process.
"""

from __future__ import annotations

import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(HERE, "src"))

from nodus import _shim as proc  # noqa: E402

PY = sys.executable


def nodus(*args: str) -> str:
    r = subprocess.run([PY, "-m", "nodus.cli", *args], capture_output=True, text=True,
                       env=dict(os.environ, NODUS_HOME=HOME, PYTHONPATH=os.path.join(HERE, "src")))
    out = (r.stdout + r.stderr).rstrip()
    print(f"$ nodus {' '.join(args)}\n{out}\n")
    return r.stdout


def spawn(script: str, cwd: str) -> tuple[int, int]:
    r = subprocess.run(["sh", "-c", f"( {script} ) >out-$$.log 2>&1 </dev/null & echo $!"], cwd=cwd,
                       capture_output=True, text=True, start_new_session=True, check=True)
    pid = int(r.stdout)
    for _ in range(50):
        if proc.starttime(pid):
            break
        time.sleep(0.05)
    STARTED.append((pid, proc.starttime(pid)))
    return pid, proc.starttime(pid)


STARTED: list[tuple[int, int]] = []
HOME = tempfile.mkdtemp(prefix="nodus-demo-store-")
WORK = tempfile.mkdtemp(prefix="nodus-demo-work-")


def main() -> int:
    print(f"store {HOME} (temporary)\nwork  {WORK} (temporary)\n")
    nodus("notify", "on", "--blinded", "trial")
    with open(os.path.join(WORK, "child.sh"), "w") as f:
        f.write(f"{PY} -c 'import time, sys; time.sleep(3); sys.exit(3)' || "
                "echo '{\"status\": \"failed\"}' > parent-rec.json\n")
    with open(os.path.join(WORK, "w.py"), "w") as f:
        f.write("import json, sys, time\n"
                "for i in range(1, 5):\n"
                "    json.dump({'done': i, 'total': 8}, open('p.tmp', 'w'))\n"
                "    __import__('os').replace('p.tmp', 'p.json')\n"
                "    time.sleep(0.5)\n"
                "json.dump({'state': sys.argv[1], 'attempt': sys.argv[2]}, open('rec.json', 'w'))\n")

    print("# 1. A parent exits 0 while its child goes on to fail\n")
    parent, _ = spawn("sh child.sh & sleep 1; exit 0", WORK)
    nodus("adopt", str(parent), "-p", "demo", "-n", "parent", "--completion-file", os.path.join(WORK, "parent-rec.json"))
    time.sleep(2.5)
    nodus("ls", "-p", "demo")
    print("(the parent is gone: only the observation ended; no outcome yet)\n")
    time.sleep(3)
    nodus("show", "@demo/parent")

    print("# 2. A capped job resumes under a different PID (the project's own ids)\n")
    p1, _ = spawn(f"{PY} w.py capped a1", WORK)
    nodus("adopt", str(p1), "-p", "demo", "-n", "train", "--external-id", "run-7", "--external-attempt", "a1",
          "--completion-file", os.path.join(WORK, "rec.json"), "--completion-map", "status=state,attempt_id=attempt",
          "--progress-file", os.path.join(WORK, "p.json"))
    time.sleep(3.5)
    nodus("observations")
    p2, _ = spawn(f"{PY} w.py completed a2", WORK)
    nodus("adopt", str(p2), "-p", "demo", "--external-id", "run-7", "--external-attempt", "a2")
    time.sleep(3.5)
    nodus("show", "@demo/train")

    print("# 3. A blinded project\n")
    p3, _ = spawn(f"{PY} w.py completed b1", WORK)
    nodus("adopt", str(p3), "-p", "trial", "-n", "arm-B-high-dose", "--progress-file", os.path.join(WORK, "p.json"))
    time.sleep(1.2)
    nodus("blinded", "-p", "trial")

    print("# 4. Local notifications (recorded in the temporary store; nothing is sent)\n")
    time.sleep(3)
    nodus("ls", "--all")
    nodus("notify")
    print("# 5. Stop observing without affecting the process\n")
    p4, s4 = spawn(f"{PY} -c 'import time; time.sleep(30)'", WORK)
    nodus("adopt", str(p4), "-p", "demo", "-n", "long")
    nodus("unobserve", "@demo/long")
    print(f"process {p4} still alive after unobserve: {proc.is_alive(p4, s4)}\n")
    return 0


if __name__ == "__main__":
    try:
        rc = main()
    finally:
        for pid, st in STARTED:  # only what this script started, verified by start time
            for p, s in [(pid, st)] + proc.descendants(pid):
                proc.signal_verified(p, s, signal.SIGKILL)
        time.sleep(2)  # the watchers see their processes gone and exit by themselves
        shutil.rmtree(HOME, ignore_errors=True)
        shutil.rmtree(WORK, ignore_errors=True)
    sys.exit(rc)
