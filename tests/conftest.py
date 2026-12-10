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
