"""The monitor panel (nodus watch), driven headless, plus the process sampler and archive."""

import asyncio
import time

import pytest

import nodus
from nodus import api, monitor as M
from nodus import states as S
from nodus.store import Store

from .conftest import TIERS, nodus as run_cli, wait_for

from nodus.tui import NodusApp


def drive(store, steps, size=(160, 45), **kw):
    """Run the app headless; `steps(app, pilot)` is an async function."""
    out = {}

    async def main():
        app = NodusApp(store, interval=0.3, **kw)
        async with app.run_test(size=size) as pilot:
            await pilot.pause(0.5)
            out["result"] = await steps(app, pilot)

    asyncio.run(main())
    return out.get("result")


@pytest.mark.parametrize("tier", TIERS)
def test_process_tree_and_usage(home, tier):
    with nodus.JobManager(home, project="mon", tier=tier):
        j = nodus.submit(["python3", "-c", "import os,time\nif os.fork()==0:\n    time.sleep(20)\nelse:\n"
                          "    x=bytearray(30*2**20)\n    t=time.time()\n    while time.time()-t<20: pass"], name="burn")
        st = Store(home)
        assert wait_for(lambda: len(M.job_processes(st, j)) >= 3, 15)
        procs = M.job_processes(st, j)
        roles = [p["role"] for p in procs]
        assert roles[0] == "supervisor" and "job" in roles and "child" in roles
        assert [p["depth"] for p in procs][:2] == [0, 1]
        rt = M.RateTracker()
        rt.rate(j, M.job_usage(st, j)["cpu_s"])
        time.sleep(1)
        u = M.job_usage(st, j)
        assert u["nprocs"] >= 2 and u["mem_bytes"] > 25 * 2**20
        assert rt.rate(j, u["cpu_s"]) > 20  # one busy loop; low bound, so a loaded machine still passes
        j.cancel()
        j.wait(timeout=20)
        assert M.job_processes(st, j) == [] and M.job_usage(st, j) is None


def test_archive_hides_and_undo(home):
    with nodus.JobManager(home, project="arch", tier="detached"):
        a = nodus.submit("true", name="old")
        a.wait(timeout=20)
        b = nodus.submit("sleep 30", name="live")
    st = Store(home)
    assert api.archive([b], st)[0][1].startswith("not archived")
    assert api.archive([a], st) == [(a, "archived")]
    assert "old" not in run_cli("ls", "-p", "arch", home=home).stdout
    assert "old" in run_cli("ls", "-p", "arch", "--archived", home=home).stdout
    run_cli("archive", "--undo", "@arch/old", home=home, check=True)
    assert "old" in run_cli("ls", "-p", "arch", home=home).stdout
    b.cancel()


def test_flow_counts_only_its_tasks_and_details_are_spaced(home):
    """A job that depends on a flow is drawn under it but is not one of its tasks (Kona report
    2.5); a detail line keeps a space between a long label and its value (2.6)."""
    with nodus.JobManager(home, project="demo", tier="detached"):
        f = nodus.flow({"name": "sweep", "task": [
            {"name": "prep", "cmd": "true"},
            {"name": "run", "cmd": "echo {x}", "matrix": {"x": [1, 2, 3, 4]}, "after": ["prep"]},
            {"name": "report", "cmd": "true", "after": ["run"]}]})
        f.wait(timeout=60)
        nodus.submit("true", name="publish", when=f).wait(timeout=30)

    async def steps(app, pilot):
        t = app.query_one("#jobs")
        row = " ".join(str(c) for c in t.get_row_at(app.row_keys.index(f"j:{f}")))
        assert "(6 tasks)" in row, row
        app.selected = "p:demo"
        app.refresh_view()
        await pilot.pause(0.3)
        details = str(app.query_one("#details").render())
        assert "Jobs       7" in details and "  succeeded 7" in details, details
        app.selected = f"j:{f}"
        app.refresh_view()
        await pilot.pause(0.3)
        assert "  succeeded 6" in str(app.query_one("#details").render())
    drive(Store(home), steps)


def test_panel_tree_filter_and_tabs(home):
    with nodus.JobManager(home, project="demo", tier="detached"):
        a = nodus.submit("echo hello-from-prep; sleep 30", name="prep")
        b = nodus.submit("echo b", name="train", when=a)
        with nodus.Scope("sweep"):
            c = nodus.submit("echo c", name="other")
        f = nodus.flow({"name": "grid", "task": [{"name": "run", "cmd": "echo {x}", "matrix": {"x": [1, 2]}}]})
        f.wait(timeout=30)
    st = Store(home)

    async def steps(app, pilot):
        keys = list(app.row_keys)
        # train hangs under prep; the scope is a node; a finished flow starts folded
        assert keys.index(f"j:{b}") == keys.index(f"j:{a}") + 1
        assert "s:demo:sweep" in keys and f"j:{c}" in keys
        assert f"j:{f}" in keys and not any(k in keys for k in (f"j:{f + 1}", f"j:{f + 2}"))
        app.selected = f"j:{f}"
        app.action_toggle_fold()
        assert f"j:{f + 1}" in app.row_keys
        # select prep, its log shows up
        t = app.query_one("#jobs")
        t.move_cursor(row=app.row_keys.index(f"j:{a}"))
        await pilot.pause(1.5)
        log = app.query_one("#logview")
        assert any("hello-from-prep" in str(line.text) for line in log.lines)
        assert "prep" in str(app.query_one("#details").render())
        await pilot.press("p")
        await pilot.pause(0.5)
        assert app.query_one("#proctable").row_count >= 2
        await pilot.press("g")
        await pilot.pause(0.7)
        assert "train" in str(app.query_one("#graph").render())
        # filter
        await pilot.press("l", "slash", "o", "t", "h", "e", "r", "enter")
        await pilot.pause(0.3)
        assert f"j:{c}" in app.row_keys and f"j:{a}" not in app.row_keys
        await pilot.press("escape")
        await pilot.pause(0.3)
        assert f"j:{a}" in app.row_keys
        # active only
        await pilot.press("a")
        await pilot.pause(0.3)
        assert f"j:{a}" in app.row_keys and f"j:{f}" not in app.row_keys
        return True

    assert drive(st, steps)
    a.cancel()


def test_panel_kill_rerun_archive(home):
    with nodus.JobManager(home, project="act", tier="detached"):
        a = nodus.submit("sleep 30", name="sleeper", grace=1)
        d = nodus.submit("false", name="bad")
        d.wait(timeout=20)
    st = Store(home)

    async def steps(app, pilot):
        t = app.query_one("#jobs")
        t.move_cursor(row=app.row_keys.index(f"j:{a}"))
        await pilot.pause(0.3)
        await pilot.press("k")
        await pilot.pause(0.3)
        await pilot.press("n")  # declined: still running
        await pilot.pause(0.3)
        assert st.refresh(a)["state"] in S.ACTIVE
        await pilot.press("k")
        await pilot.pause(0.3)
        await pilot.press("y")
        assert wait_for(lambda: st.refresh(a)["state"] == S.CANCELLED, 20)
        await pilot.pause(0.5)
        t.move_cursor(row=app.row_keys.index(f"j:{d}"))
        await pilot.pause(0.3)
        await pilot.press("r")
        await pilot.pause(0.3)
        assert len(st.attempts(d)) == 2
        assert wait_for(lambda: st.refresh(d)["state"] in S.TERMINAL, 20)
        await pilot.pause(0.5)
        await pilot.press("d", "y")
        await pilot.pause(0.6)
        assert f"j:{d}" not in app.row_keys
        return True

    assert drive(st, steps)
