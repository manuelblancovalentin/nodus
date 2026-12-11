"""Regression tests for the independent review of 14fcb90.

1. reruns go through admission (slots, flow max_parallel, conditions); skipped and
   dependency_failed jobs have explicit rerun rules;
2. accounting keeps every attempt (cumulative) as well as the latest one;
3. a flow whose task could not run because a prerequisite failed is failed, not succeeded;
4. a job in `unknown` cannot be rerun until it is resolved;
5. read-only inspection, and a no-logs / progress-only mode that never opens a job's output;
and the provenance of reruns (whose environment a rerun runs with, recorded and shown).
"""

import asyncio
import builtins
import json
import os
import time

import pytest

import nodus
from nodus import _shim as proc
from nodus import api, reconcile
from nodus import states as S
from nodus.jobspec import task_spec
from nodus.store import Store
from nodus.util import write_json_atomic

from .conftest import nodus as run_cli, wait_for


# --------------------------------------------------------------------------- 1. rerun admission


def test_rerun_waits_for_a_free_slot(home):
    with nodus.JobManager(home, project="p", tier="detached"):
        nodus.set_slots(1)
        a = nodus.submit(["true"], name="a")
        a.wait(timeout=20)
        b = nodus.submit(["sleep", "30"], name="b", grace=1)
        wait_for(lambda: b.state == S.RUNNING)
        a.rerun()
        assert a.state == S.WAITING, "a rerun took a slot that was not free"
        assert "1/1 in use" in a.queue
        assert len(Store(home).attempts(int(a))) == 1
        b.cancel()
        assert a.wait(timeout=30)["state"] == S.SUCCEEDED
        assert len(Store(home).attempts(int(a))) == 2


def test_rerun_respects_flow_max_parallel(home):
    with nodus.JobManager(home, project="p", tier="detached"):
        nodus.flow({"max_parallel": 1, "task": [
            {"name": "quick", "cmd": ["true"]},
            {"name": "slow", "cmd": ["sleep", "30"], "after": ["quick"], "grace": 1}]}, name="f")
        st = Store(home)
        quick, slow = (st.resolve_ref(f"@p/f/{k}", None)[0] for k in ("quick", "slow"))
        wait_for(lambda: st.refresh(slow)["state"] == S.RUNNING, 20)
        api.rerun(quick, st)
        assert st.refresh(quick)["state"] == S.WAITING, "rerun ignored the flow's max_parallel"
        api.cancel([slow], st)
        wait_for(lambda: st.refresh(quick)["state"] == S.SUCCEEDED and len(st.attempts(quick)) == 2, 30)


def test_rerun_of_a_dependency_failed_job_waits_for_its_dependency(home, tmp_path):
    flag = tmp_path / "flag"
    with nodus.JobManager(home, project="p", tier="detached"):
        a = nodus.submit(["sh", "-c", f"sleep 1; test -f {flag}"], name="a")
        b = nodus.submit(["true"], name="b", after=a)
        nodus.wait([a, b], timeout=30)
        assert (a.state, b.state) == (S.FAILED, S.DEPENDENCY_FAILED)
        with pytest.raises(ValueError, match="can no longer be met"):
            b.rerun()  # its dependency is still failed: refused, nothing recorded
        assert b.state == S.DEPENDENCY_FAILED
        flag.touch()
        a.rerun()
        b.rerun()
        assert b.state == S.WAITING, "b ran before its dependency succeeded"
        assert nodus.wait([a, b], timeout=30)[int(b)]["state"] == S.SUCCEEDED


def test_rerun_of_a_skipped_job_needs_ignore_condition(home):
    with nodus.JobManager(home, project="p", tier="detached"):
        a = nodus.submit(["true"], name="a")
        b = nodus.submit(["true"], name="b", when=nodus.failed(a))
        nodus.wait([a, b], timeout=30)
        assert b.state == S.SKIPPED
        with pytest.raises(ValueError, match="ignore_condition"):
            b.rerun()
        b.rerun(ignore_condition=True)
        assert b.wait(timeout=20)["state"] == S.SUCCEEDED
        ev = [e for e in Store(home).events(int(b)) if e["type"] == "rerun_requested"]
        assert ev and ev[-1]["ignore_condition"] is True


# --------------------------------------------------------------------------- 2. accounting


def _fake_attempt(store, jid, cpu_s, wall_s, code=0):
    n, ad = store.new_attempt(jid)
    t0 = time.time() - 10_000
    write_json_atomic(os.path.join(ad, "intent.json"), {"t": t0, "boot_id": proc.boot_id(), "tier": "detached", "attempt": n})
    write_json_atomic(os.path.join(ad, "exit.json"), {
        "schema": 1, "status": "exited", "exit_code": code, "signal": None, "termination": "exit",
        "started_at": t0, "ended_at": t0 + wall_s, "wall_s": wall_s,
        "rusage": {"user_s": cpu_s, "sys_s": 0.0, "maxrss_kb": 1}})


def _task(store, name, parent=None, key=None, project="acct"):
    spec = task_spec(argv=["true"], display="true", cwd="/", project=project, name=name if key is None else None,
                     parent=parent, key=key)
    return store.create_job(spec)


def test_accounting_counts_every_attempt_once(store):
    h = 3600.0
    x = _task(store, "x")
    _fake_attempt(store, x, 1 * h, 1 * h, code=1)
    _fake_attempt(store, x, 2 * h, 2 * h)
    fid = store.create_job({"kind": "flow", "project": "acct", "scope": "", "name": "f", "tags": [], "display": "flow f"})
    t1 = _task(store, None, parent=fid, key="t1")
    t2 = _task(store, None, parent=fid, key="t2")
    _fake_attempt(store, t1, 1 * h, 1 * h, code=1)
    _fake_attempt(store, t1, 2 * h, 2 * h)
    _fake_attempt(store, t2, 0.5 * h, 0.5 * h)
    for j in (x, t1, t2, fid):
        store.refresh(j)

    job = store.refresh(x)
    assert job["cpu_s"] == 2 * h and job["cpu_s_total"] == 3 * h and job["attempts"] == 2
    flow = store.refresh(fid)
    assert flow["cpu_s"] == 2.5 * h and flow["cpu_s_total"] == 3.5 * h

    proj = json.loads(run_cli("stats", "--json", "-p", "acct", home=store.home, check=True).stdout)
    assert len(proj) == 1
    assert proj[0]["cpu_hours"] == 6.5, "cumulative CPU must include every attempt"
    assert proj[0]["cpu_hours_latest"] == 4.5
    assert proj[0]["attempts"] == 5 and proj[0]["jobs"] == 3  # the flow itself is not counted again
    assert proj[0]["wall_hours"] == 6.5 and proj[0]["wall_hours_latest"] == 4.5
    flows = {d["key"]: d for d in json.loads(run_cli("stats", "--json", "--by", "flow", home=store.home, check=True).stdout)}
    assert flows["@acct/f"]["cpu_hours"] == 3.5 and flows["@acct/f"]["cpu_hours_latest"] == 2.5
    shown = run_cli("show", str(x), home=store.home, check=True).stdout
    assert "attempt 1" in shown and "all attempts" in shown and "3.00 h" in shown


# --------------------------------------------------------------------------- 3. flow aggregation


def test_flow_with_a_task_blocked_by_a_failed_prerequisite_fails(home):
    with nodus.JobManager(home, project="p", tier="detached"):
        ext = nodus.submit(["false"], name="ext")
        ext.wait(timeout=20)
        f = nodus.flow({"task": [{"name": "t", "cmd": ["true"], "after": ["@p/ext"]}]}, name="f")
        down = nodus.submit(["true"], name="down", after=f)
        res = nodus.wait([f, down], timeout=30)
        assert res[int(f)]["state"] == S.FAILED, "a flow whose task could not run is not a success"
        assert res[int(down)]["state"] == S.DEPENDENCY_FAILED
        assert not Store(home).attempts(int(down))


FLOW_TABLE = [
    # task states                                   cancel requested   flow
    ({S.SUCCEEDED: 2},                              False, S.SUCCEEDED),
    ({S.SUCCEEDED: 1, S.SKIPPED: 1},                False, S.SUCCEEDED),   # a branch not taken
    ({S.SKIPPED: 2},                                False, S.SUCCEEDED),   # nothing needed doing
    ({},                                            False, S.SUCCEEDED),   # empty flow
    ({S.SUCCEEDED: 1, S.DEPENDENCY_FAILED: 1},      False, S.FAILED),      # the review's case
    ({S.FAILED: 1, S.DEPENDENCY_FAILED: 1},         False, S.FAILED),
    ({S.TIMED_OUT: 1},                              False, S.FAILED),
    ({S.FAILED_TO_START: 1},                        False, S.FAILED),
    ({S.LOST: 1, S.SUCCEEDED: 1},                   False, S.FAILED),
    ({S.CANCELLED: 1, S.SUCCEEDED: 1},              False, S.CANCELLED),   # a task cancelled on its own
    ({S.CANCELLED: 1, S.FAILED: 1},                 False, S.FAILED),
    ({S.CANCELLED: 1, S.FAILED: 1},                 True, S.CANCELLED),    # the flow was cancelled
    ({S.SUCCEEDED: 2},                              True, S.SUCCEEDED),    # cancelled too late: all done
    ({S.UNKNOWN: 1, S.FAILED: 1},                   False, S.UNKNOWN),
    ({S.WAITING: 1, S.FAILED: 1},                   False, S.WAITING),
    ({S.RUNNING: 1, S.WAITING: 1},                  False, S.RUNNING),
    ({S.RUNNING_UNSUPERVISED: 1, S.SUCCEEDED: 1},   False, S.RUNNING),
    ({S.RUNNING: 1},                                True, S.RUNNING),
]


@pytest.mark.parametrize("counts,cancelled,expected", FLOW_TABLE)
def test_flow_truth_table(counts, cancelled, expected):
    assert S.flow_state(counts, cancelled) == expected


# --------------------------------------------------------------------------- 4. unknown


def test_unknown_cannot_be_rerun_until_resolved(store, monkeypatch):
    jid = _task(store, "u", project="u")
    n, ad = store.new_attempt(jid)
    write_json_atomic(os.path.join(ad, "intent.json"), {
        "t": time.time() - 120, "boot_id": proc.boot_id(), "tier": "systemd", "unit": "nodus-test-none.service",
        "attempt": n})
    monkeypatch.setattr(reconcile, "unit_active", lambda unit: None)  # systemd cannot be asked
    assert store.refresh(jid)["state"] == S.UNKNOWN
    with pytest.raises(ValueError, match="resolve"):
        api.rerun(jid, store)
    assert store.attempts(jid) == [1]
    api.resolve(jid, S.FAILED, "checked by hand: the unit is gone", store)
    monkeypatch.undo()
    api.rerun(jid, store, env=dict(os.environ, NODUS_TIER="detached"))
    assert api.wait([jid], store, timeout=20)[jid]["state"] == S.SUCCEEDED and store.attempts(jid) == [1, 2]


# --------------------------------------------------------------------------- 5. read-only, no logs


def _ready_but_not_admitted(store):
    """A job that any admission pass would launch at once (nothing ticks after create_job)."""
    spec = task_spec(argv=["true"], display="true", cwd="/", project="ro", name="ready", tier="detached")
    return store.create_job(spec, env=dict(os.environ))


@pytest.mark.parametrize("how", ["flag", "env"])
def test_read_only_inspection_never_admits(store, how):
    jid = _ready_but_not_admitted(store)
    pre = ["--read-only"] if how == "flag" else []
    env_home = store.home
    old = os.environ.get("NODUS_READ_ONLY")
    if how == "env":
        os.environ["NODUS_READ_ONLY"] = "1"
    try:
        for cmd in (["ls", "-a"], ["show", str(jid)], ["tree", str(jid)], ["stats"]):
            assert run_cli(*pre, *cmd, home=env_home).returncode == 0, cmd
            assert not store.attempts(jid), f"`nodus {' '.join(cmd)}` admitted a job in read-only mode"
        for cmd in (["wait", str(jid), "--timeout", "1"],):
            run_cli(*pre, *cmd, home=env_home)
            assert not store.attempts(jid), f"`nodus {' '.join(cmd)}` admitted a job in read-only mode"
        for cmd in (["cancel", str(jid)], ["rerun", str(jid)], ["priority", "5", str(jid)], ["tick"],
                    ["archive", str(jid)], ["submit", "--", "true"], ["slots", "3"]):
            r = run_cli(*pre, *cmd, home=env_home)
            assert r.returncode == 2 and "read-only mode" in r.stderr, (cmd, r.stderr)
    finally:
        if how == "env":
            if old is None:
                os.environ.pop("NODUS_READ_ONLY", None)
            else:
                os.environ["NODUS_READ_ONLY"] = old
    assert not store.attempts(jid)
    run_cli("ls", home=env_home, check=True)  # an ordinary inspection admits it
    assert store.attempts(jid)


def _drive(store, steps, **kw):
    from nodus.tui import NodusApp

    out = {}

    async def main():
        app = NodusApp(store, interval=0.2, **kw)
        async with app.run_test(size=(160, 45)) as pilot:
            await pilot.pause(0.5)
            out["r"] = await steps(app, pilot)

    asyncio.run(main())
    return out.get("r")


def test_panel_read_only_never_admits_or_acts(store):
    jid = _ready_but_not_admitted(store)

    async def steps(app, pilot):
        for _ in range(8):  # many refresh cycles, including the ones that would tick
            await pilot.pause(0.25)
        assert not store.attempts(jid)
        app.query_one("#jobs").move_cursor(row=app.row_keys.index(f"j:{jid}"))
        for key in ("t", "r", "k", "y", "d", "y", "right_square_bracket"):
            await pilot.press(key)
            await pilot.pause(0.1)
        return True

    assert _drive(store, steps, read_only=True)
    assert not store.attempts(jid)
    assert store.refresh(jid)["priority"] == 0 and not store.refresh(jid)["archived"]


def test_no_logs_mode_never_opens_output(home, monkeypatch):
    with nodus.JobManager(home, project="blind", tier="detached"):
        j = nodus.submit(["sh", "-c", "echo SECRET-$((40+2)); echo 3/10 >> $NODUS_PROGRESS; sleep 30"], name="j", grace=1)
        wait_for(lambda: j.state == S.RUNNING)
        time.sleep(0.5)
    st = Store(home)
    log = os.path.join(st.attempt_dir(int(j), 1), "output.log")
    opened = []
    real_open, real_os_open = builtins.open, os.open

    def spy_open(path, *a, **k):
        if str(path).endswith("output.log"):
            opened.append(path)
        return real_open(path, *a, **k)

    def spy_os_open(path, *a, **k):
        if str(path).endswith("output.log"):
            opened.append(path)
        return real_os_open(path, *a, **k)

    monkeypatch.setattr(builtins, "open", spy_open)
    monkeypatch.setattr(os, "open", spy_os_open)

    async def steps(app, pilot):
        app.query_one("#jobs").move_cursor(row=app.row_keys.index(f"j:{int(j)}"))
        await pilot.press("l")  # the log tab
        for _ in range(6):
            await pilot.pause(0.25)
        shown = str(app.query_one("#logpath").render())
        details = str(app.query_one("#details").render())
        return shown, details

    shown, details = _drive(st, steps, no_logs=True, read_only=True)
    monkeypatch.setattr(builtins, "open", real_open)
    monkeypatch.setattr(os, "open", real_os_open)
    assert not opened, f"the panel opened {opened}"
    assert "not shown" in shown and "SECRET-42" not in details and "3/10" in details
    r = run_cli("--no-logs", "logs", str(int(j)), home=home)
    assert r.returncode == 2 and "SECRET-42" not in r.stdout
    assert "SECRET-42" not in run_cli("--progress-only", "show", str(int(j)), home=home).stdout
    assert "SECRET-42" in open(log).read()  # it was there to be leaked
    api.cancel([int(j)], st)


# --------------------------------------------------------------------------- rerun provenance


def test_rerun_records_whose_environment_it_runs_with(home, tmp_path):
    with nodus.JobManager(home, project="prov", tier="detached"):
        j = nodus.submit(["sh", "-c", "echo $VIRTUAL_ENV"], name="j")
        j.wait(timeout=20)
    st = Store(home)
    env = dict(os.environ, VIRTUAL_ENV="/other/venv", EXTRA_SECRET="s3cret")
    api.rerun(int(j), st, env=env)
    api.wait([int(j)], st, timeout=20)
    ev = [e for e in st.events(int(j)) if e["type"] == "rerun_requested"][-1]
    assert ev["env_source"] == "rerun requester"
    assert ev["env_changed"]["VIRTUAL_ENV"] == [os.environ.get("VIRTUAL_ENV"), "/other/venv"]
    assert "EXTRA_SECRET" in ev["env_names_added"] and "s3cret" not in json.dumps(ev)
    intent = json.load(open(os.path.join(st.attempt_dir(int(j), 2), "intent.json")))
    assert intent["env_source"] == "rerun requester" and intent["origin"] == "rerun"
    intent1 = json.load(open(os.path.join(st.attempt_dir(int(j), 1), "intent.json")))
    assert intent1["env_source"] == "submission" and intent1["origin"] == "submit"
    shown = run_cli("show", str(int(j)), home=home, check=True).stdout
    assert "rerun" in shown and "VIRTUAL_ENV" in shown


def test_rerun_warns_when_the_active_environment_differs(home):
    """A rerun runs in the requester's shell: with another (or no) virtualenv, conda environment or
    set of environment modules, say so (Kona report 3.5)."""
    import subprocess
    import sys

    base = {k: v for k, v in os.environ.items() if k not in ("VIRTUAL_ENV", "CONDA_PREFIX", "LOADEDMODULES")}
    sub_env = dict(base, NODUS_HOME=home, VIRTUAL_ENV="/proj/.venv", LOADEDMODULES="gcc/13:cuda/12")

    def cli(env, *args):
        return subprocess.run([sys.executable, "-m", "nodus.cli", *args], capture_output=True, text=True,
                              env=env, timeout=60)

    r = cli(sub_env, "submit", "-p", "env", "-n", "j", "--tier", "detached", "--", "true")
    assert r.returncode == 0, r.stderr
    st = Store(home)
    jid = st.db.execute("SELECT id FROM jobs WHERE name='j'").fetchone()[0]
    api.wait([jid], st, timeout=20)
    assert st.spec(jid)["provenance"]["env"]["LOADEDMODULES"] == "gcc/13:cuda/12"
    same = cli(sub_env, "rerun", str(jid), "--wait")
    assert same.returncode == 0 and "warning" not in same.stderr, same.stderr
    other = cli(dict(base, NODUS_HOME=home, CONDA_PREFIX="/opt/conda"), "rerun", str(jid), "--wait")
    assert other.returncode == 0, other.stderr
    err = other.stderr
    assert f"warning: job {jid} reruns in this shell's environment" in err
    assert "VIRTUAL_ENV was '/proj/.venv' at submission, now unset" in err
    assert "LOADEDMODULES was 'gcc/13:cuda/12' at submission, now unset" in err
    assert "CONDA_PREFIX was unset at submission, now '/opt/conda'" in err
