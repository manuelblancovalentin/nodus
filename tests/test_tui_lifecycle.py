"""The panel's lifecycle: nothing it schedules may run, draw, read or act once it starts closing.

Textual can deliver a timer tick, a message or a dialog result after the panel began to close,
while its widgets are being removed (`run_test` closes screens before it stops the app's timers).
Each test places such a delivery at a known point, so none depends on timing.
"""

import asyncio
import os

import pytest
from textual.widgets import RichLog

import nodus
from nodus import _shim as proc
from nodus import adoption, api
from nodus import states as S
from nodus import tui
from nodus.store import Store

from .conftest import wait_for
from .test_tui import drive

MODES = [{}, {"read_only": True}, {"no_logs": True}]


def fingerprint(home: str) -> dict:
    """Every file in the store with its size and mtime: any write shows."""
    out = {}
    for root, _, files in os.walk(home):
        for f in files:
            p = os.path.join(root, f)
            try:
                st = os.stat(p)
            except FileNotFoundError:
                continue
            out[p] = (st.st_size, st.st_mtime_ns)
    return out


@pytest.fixture
def ticks(monkeypatch):
    """Count admission passes the panel starts."""
    calls = []
    real = tui.tick
    monkeypatch.setattr(tui, "tick", lambda store, *a, **k: (calls.append(1), real(store, *a, **k))[1])
    return calls


def late_deliveries(app) -> list[str]:
    """Deliver everything Textual might still deliver while closing; return the errors raised."""
    errors = []
    for name, call in (("refresh_all", app.refresh_all), ("refresh_all(tick)", lambda: app.refresh_all(force_tick=True)),
                       ("refresh_log", app.refresh_log), ("refresh_view", app.refresh_view),
                       ("tab_activated", lambda: app.on_tabbed_content_tab_activated(None)),
                       ("toggle_view", app.action_toggle_view), ("sort", lambda: app.sort_by("cpu_pct")),
                       ("sort_default", app.action_sort_default), ("resize_rows", lambda: app.action_resize_rows(2)),
                       ("resize_cols", lambda: app.action_resize_cols(-4)), ("apply_layout", app.apply_layout),
                       ("reset_layout", app.action_reset_layout),
                       ("splitter_dragged", lambda: app.on_splitter_dragged(tui.Splitter.Dragged(tui.Splitter("rows"), 3, 3)))):
        try:
            call()
        except Exception as e:  # noqa: BLE001 - the test reports every failure
            errors.append(f"{name}: {type(e).__name__}: {e}")
    return errors


@pytest.mark.parametrize("mode", MODES, ids=["normal", "read_only", "no_logs"])
@pytest.mark.parametrize("jobs", ["empty", "running"])
def test_deliveries_after_close_do_nothing(home, ticks, mode, jobs):
    st = Store(home)
    if jobs == "running":
        with nodus.JobManager(home, project="life", tier="detached"):
            jid = nodus.submit(["sleep", "60"], name="keep")
        assert wait_for(lambda: st.refresh(jid)["state"] == S.RUNNING, 15)
    seen = {}

    async def steps(app, pilot):
        seen["app"] = app
        return True

    assert drive(st, steps, **mode)
    app = seen["app"]
    assert not app.is_running
    n, before = len(ticks), fingerprint(home)
    assert late_deliveries(app) == []
    assert len(ticks) == n, "an admission pass ran after the panel closed"
    assert fingerprint(home) == before, "the store changed after the panel closed"
    if jobs == "running":
        assert st.refresh(jid)["state"] == S.RUNNING  # closing the panel never touches a job
        api.cancel([jid], st)


@pytest.mark.parametrize("mode", MODES, ids=["normal", "read_only", "no_logs"])
def test_deliveries_while_widgets_are_removed(home, ticks, monkeypatch, mode):
    """A delivery at the moment the log widget is unmounted: the CI failure, made deterministic."""
    st = Store(home)
    with nodus.JobManager(home, project="life", tier="detached"):
        jid = nodus.submit(["sh", "-c", "echo hello; sleep 60"], name="talk")
    assert wait_for(lambda: st.refresh(jid)["state"] == S.RUNNING, 15)
    state = {"errors": None}

    def on_unmount(widget):
        if widget.id == "logview" and state["errors"] is None:
            state["ticks"] = len(ticks)
            state["errors"] = late_deliveries(widget.app)
            state["after"] = len(ticks)

    monkeypatch.setattr(RichLog, "on_unmount", on_unmount, raising=False)

    async def steps(app, pilot):
        await pilot.pause(0.6)  # the log timer has run: the output is shown
        return True

    assert drive(st, steps, **mode)
    assert state["errors"] == [], state["errors"]
    assert state["after"] == state["ticks"], "an admission pass ran while the panel was closing"
    assert st.refresh(jid)["state"] == S.RUNNING
    api.cancel([jid], st)


def test_exit_stops_the_refresh_timers(home, ticks):
    st = Store(home)
    counts = {}

    async def steps(app, pilot):
        await pilot.pause(0.5)
        app.exit()
        counts["at_exit"] = len(ticks)
        await asyncio.sleep(1.0)  # several intervals: no timer may fire any more
        counts["later"] = len(ticks)
        return True

    assert drive(st, steps)
    assert counts["later"] == counts["at_exit"]


def test_dialog_answer_delivered_while_closing_cancels_nothing(home):
    """A 'yes' that reaches the cancel dialog's callback after closing began must not cancel."""
    st = Store(home)
    with nodus.JobManager(home, project="life", tier="detached"):
        jid = nodus.submit(["sleep", "60"], name="keep")
    assert wait_for(lambda: st.refresh(jid)["state"] == S.RUNNING, 15)

    async def steps(app, pilot):
        await pilot.pause(0.4)
        await pilot.press("k")  # the cancel dialog opens
        await pilot.pause(0.3)
        app.exit()  # closing has begun
        app.screen.dismiss(True)  # ... and only now the answer arrives
        await pilot.pause(0.3)
        return True

    assert drive(st, steps)
    assert st.refresh(jid)["state"] == S.RUNNING
    api.cancel([jid], st)


@pytest.mark.parametrize("mode", MODES, ids=["normal", "read_only", "no_logs"])
def test_repeated_start_and_rapid_exit(home, spawn, ticks, mode):
    """Open and close the panel many times, with a running job, an observation and an open dialog:
    no error, and neither the job nor the observation changes."""
    st = Store(home)
    with nodus.JobManager(home, project="life", tier="detached"):
        jid = nodus.submit(["sleep", "120"], name="keep")
    pid, _ = spawn("sleep 120")
    obs = adoption.adopt(st, pid, project="life", name="watched")
    assert wait_for(lambda: st.refresh(jid)["state"] == S.RUNNING and st.refresh(obs)["state"] == S.RUNNING, 15)

    for i in range(12):
        async def steps(app, pilot, i=i):
            if i % 3 == 1:
                await pilot.press("k")  # leave a dialog open at exit
            elif i % 3 == 2:
                await pilot.pause(0.35)  # let a timer run once
            return True

        assert drive(st, steps, **mode) is True
    if mode.get("read_only"):
        assert ticks == []
    assert st.refresh(jid)["state"] == S.RUNNING
    assert st.refresh(obs)["state"] == S.RUNNING and proc.is_alive(pid, None)
    api.cancel([jid], st)
