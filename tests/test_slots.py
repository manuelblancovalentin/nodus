"""Slot pools and priorities: admission order, limits, starvation, flows, changes at runtime."""

import json
import os

import pytest

import nodus
from nodus import pools as SL
from nodus import states as S
from nodus.store import Store

from .conftest import TIERS, nodus as run_cli, wait_for


def recorder(path, name, secs=0.6):
    """A job that logs its start and end, so order and concurrency can be checked."""
    return ["sh", "-c", f'echo "start {name}" >> {path}; sleep {secs}; echo "end {name}" >> {path}']


def timeline(path):
    events = [line.split() for line in open(path).read().splitlines()]
    running, peak, starts = 0, 0, []
    for kind, name in events:
        running += 1 if kind == "start" else -1
        peak = max(peak, running)
        if kind == "start":
            starts.append(name)
    return starts, peak


@pytest.mark.parametrize("tier", TIERS)
def test_limit_and_priority_order(home, tier, tmp_path):
    log = str(tmp_path / "log")
    with nodus.JobManager(home, project="p", tier=tier):
        nodus.set_slots(2)
        # long enough that nothing frees a slot before all the others are submitted, and ending
        # at different times so that exactly one job starts at each step
        jobs = [nodus.submit(recorder(log, "first", 2), name="first"),
                nodus.submit(recorder(log, "second", 3), name="second")]
        for name, prio in (("low", 0), ("mid", 5), ("high", 9), ("low2", 0)):
            jobs.append(nodus.submit(recorder(log, name), name=name, priority=prio))
        q = jobs[2]
        assert q.state == S.WAITING and "2/2 in use" in q.queue
        nodus.wait(jobs, timeout=60)
    starts, peak = timeline(log)
    assert peak == 2
    assert starts[2:] == ["high", "mid", "low", "low2"]


def test_project_limits_are_independent(home, tmp_path):
    log = str(tmp_path / "log")
    with nodus.JobManager(home, tier="detached"):
        nodus.set_slots(1, project="a")
        with nodus.Project("a"):
            a = [nodus.submit(recorder(log, f"a{i}", 0.5)) for i in range(3)]
        with nodus.Project("b"):
            b = [nodus.submit(["sleep", "0.5"]) for _ in range(3)]
            assert all(j.state in S.LAUNCHED for j in b)  # b has no limit
        nodus.wait(a + b, timeout=60)
    assert timeline(log)[1] == 1


def test_wide_job_is_not_starved_and_too_wide_does_not_block(home, tmp_path):
    log = str(tmp_path / "log")
    with nodus.JobManager(home, project="p", tier="detached"):
        nodus.set_slots(2)
        n1 = nodus.submit(recorder(log, "n1", 1.0))
        wide = nodus.submit(recorder(log, "wide", 0.3), slots=2)
        huge = nodus.submit(["true"], slots=3)
        n2 = nodus.submit(recorder(log, "n2", 0.3))  # fits now, but must not overtake 'wide'
        assert "behind higher-priority" in n2.queue or "in use" in n2.queue
        assert huge.queue == "needs 3 slots but the store limit is 2"
        free = nodus.submit(["true"], slots=0)  # takes no slot: never waits
        assert free.wait(timeout=20)["state"] == S.SUCCEEDED
        nodus.wait([n1, wide, n2], timeout=60)
        assert huge.state == S.WAITING
        nodus.set_slots(None)  # removing the limit admits it
        assert huge.wait(timeout=20)["state"] == S.SUCCEEDED
    assert timeline(log)[0] == ["n1", "wide", "n2"]


def test_flow_tasks_use_pools_and_priority_can_change(home, tmp_path):
    log = str(tmp_path / "log")
    with nodus.JobManager(home, project="p", tier="detached"):
        nodus.set_slots(1)
        blocker = nodus.submit(recorder(log, "blocker", 1.0))
        f = nodus.flow({"name": "grid", "defaults": {"priority": 1},
                        "task": [{"name": "t", "cmd": f'echo "start t{{x}}" >> {log}; sleep 0.2; echo "end t{{x}}" >> {log}',
                                  "matrix": {"x": [1, 2]}}]})
        late = nodus.submit(recorder(log, "late", 0.2), name="late")
        assert all(c.state == S.WAITING for c in f.children())
        assert late.set_priority(5) == "priority 5"
        assert late.priority == 5
        nodus.wait([blocker, f, late], timeout=60)
        assert blocker.set_priority(3).startswith("not changed")
    starts, peak = timeline(log)
    assert peak == 1 and starts == ["blocker", "late", "t1", "t2"]


def test_lowering_a_limit_never_stops_running_jobs(home):
    with nodus.JobManager(home, project="p", tier="detached"):
        a = [nodus.submit(["sleep", "1"]) for _ in range(3)]
        nodus.set_slots(1)
        assert all(j.state in S.LAUNCHED for j in a)
        b = nodus.submit(["true"])
        assert b.state == S.WAITING
        nodus.wait(a + [b], timeout=30)
        assert b.state == S.SUCCEEDED


def test_cli_slots_priority_and_reindex(home):
    run_cli("slots", "1", home=home, check=True)
    run_cli("submit", "-p", "c", "-n", "hold", "--", "sleep", "2", home=home, check=True)
    run_cli("submit", "-p", "c", "-n", "x", "-P", "3", "--", "true", home=home, check=True)
    run_cli("submit", "-p", "c", "-n", "y", "--", "true", home=home, check=True)
    ls = run_cli("ls", "-p", "c", home=home).stdout
    assert "queued" in ls and "x (p3)" in ls
    assert "slot" in run_cli("show", "c::y", home=home).stdout
    run_cli("priority", "7", "c::y", home=home, check=True)
    rows = json.loads(run_cli("slots", "--json", home=home).stdout)
    assert rows[0]["pool"] == "" and rows[0]["limit"] == 1 and rows[0]["queued"] == 2
    st = Store(home)
    assert json.load(open(os.path.join(home, "limits.json"))) == {"slots": {"": 1}}
    st.reindex()
    st = Store(home)
    assert st.db.execute("SELECT priority FROM jobs WHERE name='y'").fetchone()[0] == 7
    assert wait_for(lambda: run_cli("wait", "c::x", "c::y", home=home).returncode == 0, 30)
    assert run_cli("slots", "zero", home=home).returncode == 2
    assert run_cli("slots", "off", home=home, check=True)
    assert SL.limits(st) == {}


def test_panel_shows_queued_and_changes_priority(home):
    from .test_tui import drive

    with nodus.JobManager(home, project="ui", tier="detached"):
        nodus.set_slots(1)
        hold = nodus.submit(["sleep", "30"], name="hold", grace=1)
        q = nodus.submit(["true"], name="q")
    st = Store(home)

    async def steps(app, pilot):
        assert app.row_cells[f"j:{q}"][3].plain == "queued"
        assert "slots 1/1" in app.sub_title
        app.query_one("#jobs").move_cursor(row=app.row_keys.index(f"j:{q}"))
        await pilot.pause(0.3)
        assert "slot" in str(app.query_one("#details").render())
        await pilot.press("right_square_bracket")
        await pilot.pause(0.5)
        assert st.priority(q) == 1 and " p1" in app.row_cells[f"j:{q}"][2].plain
        return True

    assert drive(st, steps)
    hold.cancel()
