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


# --------------------------------------------------------------------------- view, sort, layout


def header_click_offset(app, key):
    """Where to click (relative to the jobs table) to hit a column's header."""
    t = app.query_one("#jobs")
    x = 0
    for col in t.ordered_columns:
        if col.key.value == key:
            return (x + 1, 0)
        x += col.get_render_width(t)
    raise KeyError(key)


def label_of(app, key):
    return str(app.query_one("#jobs").columns[key].label)


def names(app, keys=None):
    t = app.query_one("#jobs")
    return [str(t.get_row(k)[2]).strip() for k in (keys or app.row_keys)]


def _deep_tree(home):
    """Jobs in a deep scope tree, as on a shared server: vision > v1/v2 > reference/synthesis."""
    ids = {}
    with nodus.JobManager(home, project="vision", tier="detached"):
        with nodus.Scope("v1/reference"):
            ids["ref"] = nodus.submit("true", name="baseline-reference")
        with nodus.Scope("v2/synthesis"):
            ids["hls"] = nodus.submit("true", name="conv2-hls2024")
            ids["lim"] = nodus.submit("true", name="conv2-limited")
        ids["flow"] = nodus.flow({"name": "grid", "task": [{"name": "run", "cmd": "true", "matrix": {"x": [1, 2]}}]})
        ids["flow"].wait(timeout=30)
        for j in (ids["ref"], ids["hls"], ids["lim"]):
            j.wait(timeout=30)
    return {k: int(v) for k, v in ids.items()}


def test_panel_flat_view_keeps_selection(home):
    ids = _deep_tree(home)
    st = Store(home)
    task = ids["flow"] + 1

    async def steps(app, pilot):
        t = app.query_one("#jobs")
        assert "s:vision:v2/synthesis" in app.row_keys and f"j:{task}" not in app.row_keys  # tree; flow folded
        t.move_cursor(row=app.row_keys.index(f"j:{ids['hls']}"))
        await pilot.pause(0.2)
        await pilot.press("v")
        await pilot.pause(0.2)
        # flat: one row per job (the flow and its tasks too), no group rows, full references
        assert all(k.startswith("j:") for k in app.row_keys)
        assert {f"j:{ids[k]}" for k in ("ref", "hls", "lim", "flow")} | {f"j:{task}", f"j:{task + 1}"} == set(app.row_keys)
        assert app.selected == f"j:{ids['hls']}" and app.row_keys[t.cursor_row] == app.selected
        for k in app.row_keys:
            name = str(t.get_row(k)[2])
            assert name.split("  (")[0] == st.ref_of(int(k[2:])), name
        assert "@vision/v2/synthesis/conv2-hls2024" in names(app)
        assert t.columns["name"].width >= len("@vision/v2/synthesis/conv2-hls2024")
        assert [int(k[2:]) for k in app.row_keys] == sorted((int(k[2:]) for k in app.row_keys), reverse=True)
        # the 1-second refresh keeps the mode and the selection
        await pilot.pause(1.0)
        app.refresh_all()
        assert app.flat and app.selected == f"j:{ids['hls']}" and app.row_keys[t.cursor_row] == app.selected
        assert "flat" in app.sub_title
        # back to the tree, with a task of the folded flow selected: the flow unfolds
        t.move_cursor(row=app.row_keys.index(f"j:{task}"))
        await pilot.pause(0.2)
        await pilot.press("v")
        await pilot.pause(0.2)
        assert not app.flat and "p:vision" in app.row_keys
        assert app.selected == f"j:{task}" and app.row_keys[t.cursor_row] == f"j:{task}"
        assert t.columns["name"].width == app.NAME_W
        # a group row selected: flat selects its first job
        t.move_cursor(row=app.row_keys.index("s:vision:v2"))
        await pilot.pause(0.2)
        await pilot.press("v")
        await pilot.pause(0.2)
        assert app.selected in (f"j:{ids['hls']}", f"j:{ids['lim']}")
        assert app.row_keys[t.cursor_row] == app.selected
        return True

    assert drive(st, steps)


def test_panel_sort_by_header_click(home):
    with nodus.JobManager(home, project="srt", tier="detached"):
        blocker = nodus.submit("sleep 30", name="blocker")
        with nodus.Scope("x"):
            x1 = nodus.submit("true", name="beta")
            x2 = nodus.submit("true", name="alpha")
        with nodus.Scope("y"):
            y1 = nodus.submit("true", name="gamma")
        with nodus.Scope("x"):
            x3 = nodus.submit("true", name="delta")
        with nodus.Scope("z"):
            z1 = nodus.submit("true", name="later", when=blocker)  # waits: never started
        for j in (x1, x2, y1, x3):
            j.wait(timeout=30)
    st = Store(home)
    x1, x2, x3, y1, z1, blocker = map(int, (x1, x2, x3, y1, z1, blocker))

    def scope_order(app):
        return [k for k in app.row_keys if k.startswith("s:")]

    def under_x(app):
        return [int(k[2:]) for k in app.row_keys if k in {f"j:{j}" for j in (x1, x2, x3)}]

    async def steps(app, pilot):
        t = app.query_one("#jobs")
        assert scope_order(app) == ["s:srt:z", "s:srt:x", "s:srt:y"]  # default: newest first
        # tree, by ID: siblings within each group; a group by its newest job (x: x3 > y1)
        await pilot.click("#jobs", offset=header_click_offset(app, "id"))
        await pilot.pause(0.2)
        assert app.sort == ("id", False) and label_of(app, "id") == "ID ▲"
        assert scope_order(app) == ["s:srt:y", "s:srt:x", "s:srt:z"]
        assert under_x(app) == [x1, x2, x3]
        await pilot.click("#jobs", offset=header_click_offset(app, "id"))
        await pilot.pause(0.2)
        assert app.sort == ("id", True) and label_of(app, "id") == "ID ▼"
        assert scope_order(app) == ["s:srt:z", "s:srt:x", "s:srt:y"] and under_x(app) == [x3, x2, x1]
        # by NAME: groups by their own names, jobs by theirs
        await pilot.click("#jobs", offset=header_click_offset(app, "name"))
        await pilot.pause(0.2)
        assert label_of(app, "id") == "ID" and label_of(app, "name") == "NAME ▲"
        assert scope_order(app) == ["s:srt:x", "s:srt:y", "s:srt:z"] and under_x(app) == [x2, x1, x3]
        # by STARTED: a group with no started job goes last in both directions
        for rev in (False, True):
            await pilot.click("#jobs", offset=header_click_offset(app, "started"))
            await pilot.pause(0.2)
            assert app.sort == ("started", rev)
            assert scope_order(app)[-1] == "s:srt:z", scope_order(app)
        # the refresh keeps the sort and the selection
        t.move_cursor(row=app.row_keys.index(f"j:{x2}"))
        await pilot.pause(0.2)
        before = list(app.row_keys)
        await pilot.pause(1.0)
        app.refresh_all()
        assert app.row_keys == before and app.sort == ("started", True)
        assert app.row_keys[t.cursor_row] == f"j:{x2}" and label_of(app, "started") == "STARTED ▼"
        # flat: every row sorted, empty values last
        await pilot.press("v")
        await pilot.pause(0.2)
        assert app.row_keys[-1] == f"j:{z1}"
        await pilot.click("#jobs", offset=header_click_offset(app, "name"))
        await pilot.pause(0.2)
        assert names(app) == sorted(names(app), key=str.lower)
        await pilot.click("#jobs", offset=header_click_offset(app, "name"))
        await pilot.pause(0.2)
        assert names(app) == sorted(names(app), key=str.lower, reverse=True)
        await pilot.click("#jobs", offset=header_click_offset(app, "cpu_pct"))  # only the running job has a CPU%
        await pilot.pause(0.2)
        assert app.row_keys[0] == f"j:{blocker}"
        # keys: s cycles columns, S reverses, o restores the default order
        await pilot.press("o")
        await pilot.pause(0.2)
        assert app.sort is None and "▲" not in label_of(app, "cpu_pct") and "▼" not in label_of(app, "cpu_pct")
        assert [int(k[2:]) for k in app.row_keys] == sorted((int(k[2:]) for k in app.row_keys), reverse=True)
        await pilot.press("s")
        assert app.sort == ("id", False)
        await pilot.press("s", "S")
        assert app.sort == ("name", True)
        return True

    assert drive(st, steps)
    api.cancel([blocker], st)


def test_panel_splitters_drag_and_keys(home):
    st = Store(home)

    async def steps(app, pilot):
        top, details = app.query_one("#top"), app.query_one("#details_box")
        h0, w0 = top.outer_size.height, details.outer_size.width
        # drag the border under the jobs table up by 8 rows
        await pilot.mouse_down("#split_rows")
        await pilot.hover("#split_rows", offset=(10, -8))
        await pilot.pause(0.2)
        await pilot.mouse_up("#split_rows")
        await pilot.pause(0.2)
        assert top.outer_size.height == h0 - 8
        # drag the border between Details and the job tabs right by 10 columns
        await pilot.mouse_down("#split_cols")
        await pilot.hover("#split_cols", offset=(10, 0))
        await pilot.pause(0.2)
        await pilot.mouse_up("#split_cols")
        await pilot.pause(0.2)
        assert details.outer_size.width == w0 + 10
        # moving the mouse after the button is released resizes nothing
        await pilot.hover("#split_cols", offset=(5, 0))
        await pilot.pause(0.2)
        assert details.outer_size.width == w0 + 10
        # minimums
        await pilot.mouse_down("#split_rows")
        await pilot.hover("#top", offset=(10, 0))
        await pilot.pause(0.2)
        await pilot.mouse_up("#split_rows")
        await pilot.pause(0.2)
        assert top.outer_size.height == app.MIN_TOP
        # keys
        await pilot.press("J", "J")
        await pilot.pause(0.2)
        assert top.outer_size.height == app.MIN_TOP + 4
        await pilot.press("H")
        await pilot.pause(0.2)
        assert details.outer_size.width == w0 + 6
        # the refresh keeps the sizes
        await pilot.pause(1.0)
        app.refresh_all()
        await pilot.pause(0.2)
        assert (top.outer_size.height, details.outer_size.width) == (app.MIN_TOP + 4, w0 + 6)
        await pilot.press("equals_sign")
        await pilot.pause(0.2)
        assert (top.outer_size.height, details.outer_size.width) == (h0, w0)
        return True

    assert drive(st, steps)


def test_log_keeps_its_horizontal_scroll_while_lines_arrive(store):
    """Scrolled right to read long lines, the log stays there as the job writes more."""
    jid = api_submit_long_lines(store)

    async def steps(app, pilot):
        log = app.query_one("#logview")
        for _ in range(20):
            await pilot.pause(0.25)
            if len(log.lines) >= 5:
                break
        log.scroll_to(x=100, animate=False)
        seen = []
        for _ in range(8):
            await pilot.pause(0.25)
            seen.append((round(log.scroll_x), len(log.lines)))
        return seen

    seen = drive(store, steps)
    assert seen[-1][1] > seen[0][1]  # lines kept arriving
    assert all(x == 100 for x, _ in seen), seen
    api.cancel([jid], store)


def api_submit_long_lines(store):
    from nodus.jobspec import submit_command

    return submit_command(store, ["python3", "-u", "-c",
                                  "import time\nfor i in range(100):\n    print(str(i % 10) * 300, flush=True)\n"
                                  "    time.sleep(0.1)"], tier="detached", project="hs")


def test_long_names_keep_both_ends_and_scroll_on_the_current_row(store):
    from nodus.jobspec import submit_command
    from nodus.tui import fit_middle, marquee
    from rich.text import Text

    assert fit_middle(Text("abcdefghijklmnopqrstuvwxyz"), 10).plain == "abcdef…xyz"
    assert fit_middle(Text("short"), 10).plain == "short"
    assert marquee(Text("abcdef"), 4, 0).plain == "abcd"
    assert marquee(Text("abcdef"), 4, 3).plain == "def "

    long = "a-very-long-experiment-name-for-the-sweep-run-07"
    jid = submit_command(store, ["sleep", "30"], tier="detached", project="mq", name=long)

    async def steps(app, pilot):
        t = app.query_one("#jobs")
        key = f"j:{jid}"
        row = app.row_keys.index(key)
        t.move_cursor(row=row, animate=False)
        first = t.get_cell(key, "name").plain
        await pilot.pause(0.25 * 12)
        later = t.get_cell(key, "name").plain
        return first, later

    first, later = drive(store, steps)
    assert "…" in first and first.rstrip().endswith("run-07")
    assert later != first and "…" not in later  # it scrolls through the full name
    api.cancel([jid], store)


def test_log_text_can_be_selected_and_references_copied(store):
    from nodus.jobspec import submit_command

    jid = submit_command(store, ["sh", "-c", "echo first-line; echo second-line; sleep 30"], tier="detached",
                         project="sel", name="sel")

    async def steps(app, pilot):
        t = app.query_one("#jobs")
        t.move_cursor(row=app.row_keys.index(f"j:{jid}"), animate=False)
        log = app.query_one("#logview")
        for _ in range(20):
            await pilot.pause(0.25)
            if len(log.lines) >= 2:
                break
        await pilot.mouse_down(log, offset=(0, 0))
        await pilot.hover(log, offset=(30, 1))
        await pilot.mouse_up(log, offset=(30, 1))
        await pilot.pause(0.2)
        selected = app.screen.get_selected_text()
        copied = []
        app.copy_to_clipboard = copied.append
        await pilot.press("c")
        return selected, copied

    selected, copied = drive(store, steps)
    assert "first-line" in selected and "second-line" in selected
    assert copied == ["@sel/sel"]
    api.cancel([jid], store)


def test_stats_and_stores_views(store):
    from nodus.jobspec import submit_command

    for cmd in (["true"], ["false"]):
        submit_command(store, cmd, tier="detached", project="views")
    assert wait_for(lambda: all(r["state"] in S.TERMINAL for r in store.db.execute("SELECT state FROM jobs")), 20)

    async def steps(app, pilot):
        seen = {}
        await pilot.press("2")
        await pilot.pause(1.5)  # the jobs table keeps refreshing underneath
        seen["stats"] = (type(app.screen).__name__, str(app.screen.query_one("#view_body").render()))
        await pilot.press("m")
        seen["metric"] = app.screen.metric
        await pilot.press("g")
        seen["group"] = app.screen.group
        await pilot.press("3")
        await pilot.pause(0.2)
        seen["stores"] = (type(app.screen).__name__, str(app.screen.query_one("#view_body").render()))
        await pilot.press("1")
        await pilot.pause(0.5)
        seen["back"] = type(app.screen).__name__
        return seen

    seen = drive(store, steps)
    assert seen["stats"][0] == "StatsView" and "views" in seen["stats"][1] and "50%" in seen["stats"][1]
    assert seen["metric"] == "wall" and seen["group"] == "tag"
    assert seen["stores"][0] == "StoresView" and "views" in seen["stores"][1] and "2 jobs" in seen["stores"][1]
    assert seen["back"] not in ("StatsView", "StoresView")


def test_states_cycles_gauges_and_stalls_in_the_panel(store):
    """A job reporting a state, cycles and a gauge, then going silent past its --stall-after."""
    from nodus.jobspec import submit_command

    j = submit_command(store, ["/bin/sh", "-c", "nodus progress --state fetching --cycle --gauge queue=7 "
                               "&& nodus progress --cycle && sleep 30"], project="kinds", tier="detached",
                       stall_after="1s")
    from nodus import milestones as MS
    assert wait_for(lambda: ((MS.summary(store, j) or {}).get("cycles") or {}).get("count") == 2, 20)
    time.sleep(1.5)

    async def steps(app, pilot):
        app.refresh_view()
        await pilot.pause(0.3)
        t = app.query_one("#jobs")
        row = " ".join(str(c) for c in t.get_row_at(app.row_keys.index(f"j:{j}")))
        assert "stalled" in row and "fetching" in row, row
        app.selected = f"j:{j}"
        app.refresh_view()
        await pilot.pause(0.3)
        details = str(app.query_one("#details").render())
        assert "Stalled" in details and "State      fetching" in details, details
        assert "Cycles     cycle 2" in details and "Gauge      queue 7" in details, details
    drive(store, steps)
    api.cancel([j], store)


def test_metrics_in_the_panel(store):
    from nodus.jobspec import submit_command
    from nodus import milestones as MS
    import sys

    j = submit_command(store, [sys.executable, "-c", "import nodus, time\n"
                               "[nodus.metric('loss', 1 / k) for k in range(1, 200)]\ntime.sleep(30)"],
                       project="metrics", tier="detached", metric_spec="loss:min,plateau=5%/20,target=0.001")
    assert wait_for(lambda: ((MS.summary(store, j) or {}).get("metrics", {}).get("loss") or {}).get("n") == 199, 20)

    async def steps(app, pilot):
        app.selected = f"j:{j}"
        app.refresh_view()
        await pilot.pause(0.3)
        row = " ".join(str(c) for c in app.query_one("#jobs").get_row_at(app.row_keys.index(f"j:{j}")))
        assert "loss 0.005025" in row, row
        details = str(app.query_one("#details").render())
        assert "Metric     loss 0.005025 · improving" in details and "target 0.001" in details, details
        assert "▁" in details
    drive(store, steps)
    api.cancel([j], store)
