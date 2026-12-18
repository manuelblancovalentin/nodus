import json
import os
import subprocess
import sys
import signal
import time

import pytest

from nodus import _shim as proc
from nodus import launch as L
from nodus.store import Store

HAS_SYSTEMD = L.systemd_available()

TIERS = ["detached"] + (["systemd"] if HAS_SYSTEMD else [])


@pytest.fixture(autouse=True)
def _private_store_list(tmp_path, monkeypatch):
    """Never record test stores in the user's own list of stores."""
    monkeypatch.setenv("NODUS_STORES_FILE", str(tmp_path / "nodus-stores.json"))


@pytest.fixture
def home(tmp_path, monkeypatch):
    h = tmp_path / "store"
    monkeypatch.setenv("NODUS_HOME", str(h))
    monkeypatch.delenv("NODUS_INDEX_DIR", raising=False)
    monkeypatch.delenv("NODUS_TIER", raising=False)
    monkeypatch.setenv("NODUS_PROJECT", "test")
    yield str(h)
    _cleanup(str(h))


def _cleanup(h: str) -> None:
    """Never leave units or processes behind: stop this store's units, kill its shims."""
    meta = os.path.join(h, "store.json")
    if not os.path.exists(meta):
        return
    sid = json.load(open(meta))["store_id"]
    if HAS_SYSTEMD:
        subprocess.run(["systemctl", "--user", "stop", f"nodus-{sid}-*"], capture_output=True, timeout=60)
        subprocess.run(["systemctl", "--user", "reset-failed", f"nodus-{sid}-*"], capture_output=True, timeout=30)
    from nodus import api

    st = Store(h)
    st.refresh_active()
    active = [r["id"] for r in st.db.execute("SELECT id FROM jobs WHERE kind='task' AND state IN "
                                             "('starting','running','stopping','running_unsupervised')")]
    observed = [j for j in active if st.spec(j).get("observed")]
    if observed:  # never signalled: stop watching (the test's own workloads are killed by the test)
        api.unobserve(observed, st)
        active = [j for j in active if j not in observed]
    if active:
        api.cancel(active, st)
        try:
            api.wait(active, st, timeout=20)
        except TimeoutError:
            pass
    st.close()


@pytest.fixture
def store(home):
    st = Store(home)
    yield st
    st.close()


def nodus(*args, home=None, input=None, check=False, timeout=120):
    env = dict(os.environ)
    if home:
        env["NODUS_HOME"] = home
    r = subprocess.run([sys.executable, "-m", "nodus.cli", *args], capture_output=True, text=True,
                       input=input, env=env, timeout=timeout)
    if check and r.returncode != 0:
        raise AssertionError(f"nodus {args} -> {r.returncode}\n{r.stdout}\n{r.stderr}")
    return r


def wait_for(pred, timeout=15.0, step=0.05):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        v = pred()
        if v:
            return v
        time.sleep(step)
    raise AssertionError("condition not reached in time")


def proc_alive(pid: int) -> bool:
    try:
        with open(f"/proc/{pid}/stat") as f:
            return f.read().rsplit(")", 1)[1].split()[0] not in ("Z", "X")
    except OSError:
        return False


_GATE = """import os, sys, time
path = os.environ.get("NODUS_TEST_GATE") or sys.argv[1]
open(path + ".ready", "w").close()
deadline = time.monotonic() + 120
while not os.path.exists(path + ".go"):
    if time.monotonic() > deadline:
        sys.exit(3)  # never released: end, so a forgotten gate cannot hang anything
    time.sleep(0.02)
"""


class Gate:
    """Synthetic targets that end only when the test says so.

    `cmd(name)` is a command that announces it is running (`ready(name)` waits for that) and then
    blocks until `release(name)`, at most 120 s. A target built on it cannot end while nodus is
    still registering it, however slow the machine is, so tests never depend on a sleep being
    long enough.
    """

    def __init__(self, d):
        self.d, self.script, self.names = d, d / "gate.py", set()
        self.script.write_text(_GATE)

    def cmd(self, name: str) -> str:
        self.names.add(name)
        return f"{sys.executable} {self.script} {self.d / name}"

    def env(self, name: str) -> str:
        """`NODUS_TEST_GATE=...`: for a script that runs the gate itself (`exec(open(gate).read())`)."""
        self.names.add(name)
        return f"NODUS_TEST_GATE={self.d / name}"

    def ready(self, name: str, timeout: float = 30) -> None:
        wait_for(lambda: (self.d / f"{name}.ready").exists(), timeout)

    def release(self, name: str) -> None:
        (self.d / f"{name}.go").touch()


@pytest.fixture
def gate(tmp_path):
    g = Gate(tmp_path)
    yield g
    for name in g.names:  # let anything still waiting end; `spawn` then kills what is left
        g.release(name)


@pytest.fixture
def spawn(tmp_path):
    """Start `( SCRIPT ) > LOG &` detached from the test (orphaned); returns (pid, log path)."""
    started = []

    def start(script: str, log: str = "out.log"):
        path = tmp_path / log
        r = subprocess.run(["sh", "-c", f"( {script} ) >{path} 2>&1 </dev/null & echo $!"], cwd=tmp_path, start_new_session=True,
                           capture_output=True, text=True, check=True)  # (`cd && (..) &` would give a wrapper's pid)
        pid = int(r.stdout.strip())
        wait_for(lambda: proc.proc_stat(pid) is not None)  # /proc says ESRCH while it execs
        time.sleep(0.2)
        started.append((pid, wait_for(lambda: proc.starttime(pid))))
        return pid, str(path)

    yield start
    for pid, st in started:  # only what this test started, verified by start time
        for p, s in [(pid, st)] + proc.descendants(pid):
            proc.signal_verified(p, s, signal.SIGKILL)
