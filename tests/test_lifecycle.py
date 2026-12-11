"""Acceptance tests T0.1-T0.8 (ROADMAP Stage 1) plus core lifecycle, on every available tier."""

import json
import os
import signal
import sys
import textwrap
import time

import pytest

from nodus import _shim as proc
from nodus import api
from nodus import launch as L
from nodus import states as S

from .conftest import HAS_SYSTEMD, TIERS, proc_alive, wait_for

PY = sys.executable


def py(code: str) -> list[str]:
    return [PY, "-c", textwrap.dedent(code)]


def submit(store, cmd, tier, **kw):
    return api.submit(cmd, store=store, tier=tier, **kw)


def shim_record(store, jid, n=1):
    path = os.path.join(store.attempt_dir(jid, n), "shim.json")
    return wait_for(lambda: os.path.exists(path) and json.load(open(path)))


@pytest.mark.parametrize("tier", TIERS)
def test_success_and_exit_code(store, tier):
    jid = submit(store, ["sh", "-c", "echo hello; exit 7"], tier)
    res = api.wait([jid], store, timeout=30)[jid]
    assert res["state"] == S.FAILED and res["exit_code"] == 7
    assert api.exit_code_for(res) == 7
    log = open(os.path.join(store.attempt_dir(jid, 1), "output.log")).read()
    assert log == "hello\n"
    ok = submit(store, ["true"], tier)
    assert api.wait([ok], store, timeout=30)[ok]["state"] == S.SUCCEEDED


@pytest.mark.parametrize("tier", TIERS)
def test_env_secrets_not_left_on_disk(store, tier):
    jid = submit(store, ["sh", "-c", 'printf "%s" "$NODUS_TEST_SECRET"'], tier,
                 env={**os.environ, "NODUS_TEST_SECRET": "s3cr3t"})
    api.wait([jid], store, timeout=30)
    assert open(os.path.join(store.attempt_dir(jid, 1), "output.log")).read() == "s3cr3t"
    for root, _, files in os.walk(store.job_dir(jid)):
        for f in files:
            if f != "output.log":
                assert "s3cr3t" not in open(os.path.join(root, f)).read(), f
    spec = store.spec(jid)
    assert "NODUS_TEST_SECRET" in spec["provenance"]["env_names"]


DAEMON_TREE = """
import os, sys, time
open(sys.argv[1] + ".main", "w").write(str(os.getpid()))
if os.fork() == 0:
    os.setsid()                      # escape the session and process group
    if os.fork() == 0:
        open(sys.argv[1] + ".daemon", "w").write(str(os.getpid()))
        time.sleep(300)
    os._exit(0)
time.sleep(300)
"""


@pytest.mark.parametrize("tier", TIERS)
def test_T01_cancel_kills_whole_tree(store, tier, tmp_path):
    """T0.1: a setsid double-forked daemon is found and killed by cancel; 0 survivors."""
    mark = str(tmp_path / "p")
    jid = submit(store, [PY, "-c", DAEMON_TREE, mark], tier, grace=2)
    daemon = int(wait_for(lambda: os.path.exists(mark + ".daemon") and open(mark + ".daemon").read()))
    main = int(open(mark + ".main").read())
    assert proc_alive(daemon) and proc_alive(main)
    api.cancel([jid], store)
    res = api.wait([jid], store, timeout=30)[jid]
    assert res["state"] == S.CANCELLED
    wait_for(lambda: not proc_alive(daemon) and not proc_alive(main), timeout=10)


@pytest.mark.parametrize("tier", TIERS)
def test_leftovers_killed_after_main_exits(store, tier, tmp_path):
    mark = str(tmp_path / "p")
    code = DAEMON_TREE.rstrip()
    code = code[: code.rfind("time.sleep(300)")] + "time.sleep(0.5)\n"  # main exits, daemon stays
    jid = submit(store, [PY, "-c", code, mark], tier)
    res = api.wait([jid], store, timeout=30)[jid]
    assert res["state"] == S.SUCCEEDED
    daemon = int(open(mark + ".daemon").read())
    wait_for(lambda: not proc_alive(daemon), timeout=10)
    ex = json.load(open(os.path.join(store.attempt_dir(jid, 1), "exit.json")))
    assert ex["leftovers_killed"] >= 1
    assert any("leftover process" in e for e in res["evidence"])


@pytest.mark.parametrize("tier", TIERS)
def test_T02_record_survives_manager(store, tier):
    """T0.2: no nodus process is alive while the job runs; the exit is still recorded."""
    jid = submit(store, ["sh", "-c", "sleep 0.5; exit 4"], tier)
    # the submitting process (this test) holds no handle on the job: poll files only
    path = os.path.join(store.attempt_dir(jid, 1), "exit.json")
    wait_for(lambda: os.path.exists(path), timeout=30)
    assert json.load(open(path))["exit_code"] == 4
    assert store.refresh(jid)["state"] == S.FAILED


@pytest.mark.parametrize("tier", TIERS)
def test_T03_supervisor_death(store, tier, tmp_path):
    """T0.3: killing the shim leaves the job alive and visible as running_unsupervised; cancel
    still stops it, and the result is cancelled (never succeeded/failed)."""
    if tier == "systemd" and (L.systemd_version() or 0) < 250:
        pytest.skip("needs systemd >= 250 (ExitType=cgroup)")
    jid = submit(store, ["sleep", "300"], tier, grace=2)
    rec = shim_record(store, jid)
    os.kill(rec["shim"]["pid"], signal.SIGKILL)
    st = wait_for(lambda: (s := store.refresh(jid))["state"] == S.RUNNING_UNSUPERVISED and s, timeout=10)
    assert "supervisor died" in st["evidence"][0]
    assert proc_alive(rec["job"]["pid"])
    api.cancel([jid], store)
    wait_for(lambda: not proc_alive(rec["job"]["pid"]), timeout=15)
    assert wait_for(lambda: store.refresh(jid)["state"] == S.CANCELLED, timeout=10)


@pytest.mark.parametrize("tier", TIERS)
def test_supervisor_death_then_job_ends_is_lost(store, tier):
    jid = submit(store, ["sleep", "1"], tier)
    rec = shim_record(store, jid)
    os.kill(rec["shim"]["pid"], signal.SIGKILL)
    wait_for(lambda: not proc_alive(rec["job"]["pid"]), timeout=10)
    st = wait_for(lambda: (s := store.refresh(jid))["state"] in S.TERMINAL and s, timeout=10)
    assert st["state"] == S.LOST  # outcome unknown: never reported as succeeded/failed


def test_T04_reboot_is_lost(store, monkeypatch):
    """T0.4 (simulated): a different boot id turns a running attempt into lost."""
    jid = submit(store, ["sleep", "300"], "detached", grace=1)
    shim_record(store, jid)
    monkeypatch.setattr(proc, "boot_id", lambda: "another-boot")
    st = store.refresh(jid)
    assert st["state"] == S.LOST and "rebooted" in st["evidence"][0]
    monkeypatch.undo()
    api.cancel([jid], store)


BURN = """
import os, sys, time
def burn(sec):
    t = time.process_time()
    while time.process_time() - t < sec:
        pass
if sys.argv[1] == "ign":
    import signal
    signal.signal(signal.SIGCHLD, signal.SIG_IGN)   # children are auto-reaped
kids = []
for _ in range(4):
    pid = os.fork()
    if pid == 0:
        burn(0.5)
        os._exit(0)
    kids.append(pid)
if sys.argv[1] != "ign":
    for k in kids:
        os.waitpid(k, 0)
else:
    time.sleep(3)
"""


@pytest.mark.parametrize("tier", TIERS)
def test_T05_cpu_accounting(store, tier):
    """T0.5: 4 short-lived children burning 0.5 CPU-s each -> 2.0 CPU-s within 5% + python start-up."""
    jid = submit(store, [PY, "-c", BURN, "wait"], tier)
    st = api.wait([jid], store, timeout=60)[jid]
    assert st["state"] == S.SUCCEEDED
    assert 1.9 <= st["cpu_s"] <= 2.4, st
    assert st["cpu_source"] == ("cgroup" if tier == "systemd" else "rusage")


@pytest.mark.skipif(not HAS_SYSTEMD, reason="needs tier A")
def test_T05b_auto_reaped_children_counted_in_tier_a(store):
    jid = submit(store, [PY, "-c", BURN, "ign"], "systemd")
    st = api.wait([jid], store, timeout=60)[jid]
    assert 1.9 <= st["cpu_s"] <= 2.4, st  # the cgroup sees everything


def test_T05b_tier_b_limitation_documented(store):
    """Tier B cannot see children auto-reaped by a SIG_IGN parent (documented limitation)."""
    jid = submit(store, [PY, "-c", BURN, "ign"], "detached")
    st = api.wait([jid], store, timeout=60)[jid]
    assert st["cpu_s"] < 1.0 and st["cpu_source"] == "rusage"


def test_T07_pid_reuse_never_signalled():
    """T0.7: a pidfd + start-time check refuses to signal a process that is not the one recorded."""
    import subprocess

    p = subprocess.Popen(["sleep", "30"])
    try:
        real = proc.starttime(p.pid)
        assert not proc.signal_verified(p.pid, real + 1, signal.SIGKILL)  # "a recycled pid"
        time.sleep(0.1)
        assert p.poll() is None
        assert proc.signal_verified(p.pid, real, signal.SIGKILL)
        assert p.wait(5) == -signal.SIGKILL
    finally:
        if p.poll() is None:
            p.kill()


def test_T08_crash_before_launch_never_duplicates(store):
    """T0.8: an attempt that was claimed (intent written) but never launched is judged
    failed_to_start once stale, and a rerun gets a new attempt number."""
    jid = submit(store, ["true"], "detached")
    api.wait([jid], store, timeout=30)
    n, adir = store.new_attempt(jid)
    from nodus.util import write_json_atomic

    write_json_atomic(os.path.join(adir, "intent.json"),
                      {"t": time.time() - 120, "boot_id": proc.boot_id(), "tier": "detached", "attempt": n})
    st = store.refresh(jid)
    assert st["state"] == S.FAILED_TO_START and st["attempt"] == 2
    api.rerun(jid, store)
    assert api.wait([jid], store, timeout=30)[jid]["state"] == S.SUCCEEDED
    assert store.attempts(jid) == [1, 2, 3]


@pytest.mark.parametrize("tier", TIERS)
def test_cancel_immediately_after_submit(store, tier):
    """Cancelling in the first instant (supervisor not set up yet) gives cancelled, at once."""
    for _ in range(3):
        jid = submit(store, ["sleep", "30"], tier, grace=1)
        api.cancel([jid], store)
        st = api.wait([jid], store, timeout=15)[jid]
        assert st["state"] == S.CANCELLED, st


@pytest.mark.parametrize("tier", TIERS)
def test_time_limit(store, tier):
    jid = submit(store, ["sleep", "60"], tier, time_limit="1s", grace=1)
    st = api.wait([jid], store, timeout=30)[jid]
    assert st["state"] == S.TIMED_OUT and api.exit_code_for(st) == 121


@pytest.mark.parametrize("tier", TIERS)
def test_exec_failure(store, tier):
    jid = submit(store, ["/nonexistent/binary"], tier)
    st = api.wait([jid], store, timeout=30)[jid]
    assert st["state"] == S.FAILED_TO_START and api.exit_code_for(st) == 124
    if tier == L.TIER_SYSTEMD:  # a failed unit would leave the user manager "degraded" (Kona report 2.3)
        unit = json.load(open(os.path.join(store.attempt_dir(jid, 1), "intent.json")))["unit"]

        def unloaded():
            r = L.subprocess.run(["systemctl", "--user", "show", unit, "-p", "LoadState,ActiveState", "--value"],
                                 capture_output=True, text=True)
            return r.stdout.split() == ["not-found", "inactive"]
        assert wait_for(unloaded, timeout=10), f"{unit} is still loaded"


@pytest.mark.parametrize("tier", TIERS)
def test_term_ignoring_job_is_killed_after_grace(store, tier):
    code = "import signal,time; signal.signal(signal.SIGTERM, signal.SIG_IGN); time.sleep(300)"
    jid = submit(store, [PY, "-c", code], tier, grace=1)
    shim_record(store, jid)
    time.sleep(0.3)
    t0 = time.monotonic()
    api.cancel([jid], store)
    st = api.wait([jid], store, timeout=30)[jid]
    assert st["state"] == S.CANCELLED and st["signal"] == "SIGKILL"
    assert time.monotonic() - t0 < 10


def test_resolve_overlay(store, monkeypatch):
    jid = submit(store, ["sleep", "300"], "detached", grace=1)
    shim_record(store, jid)
    monkeypatch.setattr(proc, "boot_id", lambda: "other")
    st = api.resolve(jid, "succeeded", "outputs verified", store)
    assert st["state"] == S.SUCCEEDED and st["resolved"] and st["recorded_state"] == S.LOST
    monkeypatch.undo()
    api.cancel([jid], store)
