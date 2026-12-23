"""Estimates of time left (forecast.py), and steps that run side by side.

The numbers come from a replayed run shaped like a real one that nodus mispredicted for hours:
many alike steps, three at a time, each fast at first and slow at the end, preceded by short
unlike ones. The old estimate (a straight line from the job's start) and the old folding (a step
reporting closed every other one) are measured too, so the gain stays visible."""

import json
import math
import random
import statistics
import sys
import time

import pytest

import nodus
from nodus import api
from nodus import forecast as FC
from nodus import milestones as MS
from nodus.store import Store

from .conftest import TIERS, nodus as cli, wait_for
from .test_tui import drive

SHARDS, AT_ONCE, TOTAL, DUR = 24, 3, 500, 600.0


def shape(x: float) -> float:
    """Fraction done after a share x of a shard's time: fast at first, slow at the end."""
    return 1 - (1 - x) ** 2


def parallel_run(seed: int = 1, declare: bool = True, flag: bool = False) -> tuple[list[dict], float]:
    """The lines of a job: two short unlike steps, then SHARDS shards AT_ONCE at a time, each
    reporting about every 10 s; and when the job ends."""
    rnd = random.Random(seed)
    lines = []
    if declare:
        lines.append({"steps": ["setup", "check"] + [f"shard-{i:02d}" for i in range(SHARDS)],
                      **({"parallel": True} if flag else {}), "t": 0.0})
    for k in range(0, 21):
        lines.append({"step": "setup", "done": k, "total": 20, "t": 1.0 + k * 0.5})
    for k in range(0, 41):
        lines.append({"step": "check", "done": k, "total": 40, "t": 12.0 + k * 2})
    slots = [12.0 + 5] * AT_ONCE  # shards start while "check" still runs
    for i in range(SHARDS):
        slot = min(range(AT_ONCE), key=lambda s: slots[s])
        start, dur = slots[slot], DUR * rnd.uniform(0.99, 1.01)
        t = start
        while t < start + dur:
            done = math.floor(TOTAL * shape((t - start) / dur))
            lines.append({"step": f"shard-{i:02d}", "done": done, "total": TOTAL, "t": t})
            t += rnd.uniform(8, 12)
        lines.append({"step": f"shard-{i:02d}", "done": TOTAL, "total": TOTAL, "t": start + dur})
        slots[slot] = start + dur + 0.5
    lines.sort(key=lambda e: e["t"])
    return lines, max(slots) - 0.5


def replay(lines, every=1):
    """(now, summary) after each line."""
    st = MS.new_state()
    for i, ev in enumerate(lines):
        MS.apply(st, ev)
        if i % every == 0:
            yield ev["t"] + 0.5, MS.from_state(st, "running")


def ratios(lines, end, after=0.0, per_step=False):
    out = []
    for now, pg in replay(lines):
        if now < after:
            continue
        if per_step:
            for name, e in FC.steps(pg, now).items():
                m = next(m for m in pg["milestones"] if m["name"] == name)
                if FC.family(m) != "shard-#":
                    continue
                real = next(ev["t"] for ev in lines if ev.get("step") == name and ev["done"] == TOTAL)
                if real > now:
                    out.append(e["s"] / (real - now))
        else:
            e = FC.job(pg, now)
            if e and end > now:
                out.append(e["s"] / (end - now))
    return out


# --------------------------------------------------------------------------- folding


def test_steps_that_interleave_are_parallel_and_stay_open():
    lines, _ = parallel_run(declare=False)
    st = MS.new_state()
    for ev in lines[:200]:
        MS.apply(st, ev)
    assert st["parallel"]  # a shard came back after another one reported
    running = [m["name"] for m in st["milestones"] if MS._active(m)]
    assert sum(n.startswith("shard") for n in running) == AT_ONCE
    assert st["max_running"]["shard-#"] == AT_ONCE


def test_the_old_folding_counted_every_other_shard_as_done():
    """0.3.0 closed a step whenever another one reported: with steps not declared, the job looked
    nearly done as soon as the shards started. Now each counts its own share."""
    from .compat import milestones_0_3_0 as OLD

    lines, _ = parallel_run(declare=False)
    old, new = OLD.new_state(), MS.new_state()
    for ev in lines[:40]:
        OLD.apply(old, ev)
        MS.apply(new, ev)
    assert OLD.overall(old) > 0.8 and MS.overall(new) < 0.4


def test_a_declared_flag_makes_them_parallel_before_any_comes_back():
    st = MS.new_state()
    MS.apply(st, {"steps": ["a", "b"], "parallel": True})
    MS.apply(st, {"step": "a", "done": 1, "total": 10, "t": 1})
    MS.apply(st, {"step": "b", "done": 1, "total": 10, "t": 2})
    assert st["parallel"] and not any(m["closed"] for m in st["milestones"])


def test_sequential_steps_still_close_when_the_next_starts():
    st = MS.new_state()
    for ev in ({"step": "prep", "done": 3, "total": 10, "t": 1}, {"step": "train", "done": 1, "total": 5, "t": 2}):
        MS.apply(st, ev)
    assert not st["parallel"] and st["milestones"][0]["closed"] and MS.overall(st) == pytest.approx(0.6)


# --------------------------------------------------------------------------- estimates


def test_job_estimate_follows_the_real_end():
    lines, end = parallel_run()
    new = ratios(lines, end, after=DUR + 60)  # once two shards have finished
    assert 0.95 < statistics.median(new) < 1.05
    q = statistics.quantiles(new, n=10)
    assert q[0] > 0.9 and q[-1] < 1.1, q


def test_the_old_straight_line_was_far_off():
    """For the record: a line from the start through the overall fraction, on the same run."""
    lines, end = parallel_run()
    old = [MS.eta(None, pg["fraction"], 0.5, now) / (end - now) for now, pg in replay(lines)
           if now > DUR + 60 and end > now and MS.eta(None, pg["fraction"], 0.5, now)]
    assert statistics.median(old) < 0.85 and statistics.quantiles(old, n=10)[0] < 0.65


def test_step_estimates_learn_from_finished_siblings():
    lines, end = parallel_run()
    r = ratios(lines, end, after=DUR + 60, per_step=True)
    assert len(r) > 100 and 0.95 < statistics.median(r) < 1.05
    early = ratios(lines, end, after=0, per_step=True)[:50]  # own rate only: the slow end is missed
    assert statistics.median(early) < 0.8


def test_ranges_hold_the_real_end_most_of_the_time():
    lines, end = parallel_run(seed=3)
    inside = total = 0
    for now, pg in replay(lines):
        e = FC.job(pg, now)
        if now > DUR + 60 and e and e["hi"] is not None and end > now:
            total += 1
            inside += e["lo"] * 0.98 <= end - now <= e["hi"] * 1.02
    assert total > 100 and inside / total > 0.6


def test_undeclared_steps_give_a_lower_bound():
    lines, end = parallel_run(declare=False)
    pg = list(replay(lines[:400]))[-1][1]
    e = FC.job(pg, pg["last_t"] + 1)
    assert e and e["partial"] and MS.eta_text(e).startswith("eta ≥ ")


def test_silence_counts_once_it_is_longer_than_usual():
    """Reports every 10 s, 1 % each; then silence. Right after the last report the estimate is
    the straight continuation; three minutes of silence later it says the work went slower."""
    trace = [(float(t), t / 1000) for t in range(0, 401, 10)]  # 40 % after 400 s
    soon = FC.from_rate(trace, 401.0)
    late = FC.from_rate(trace, 400.0 + 180)
    assert soon["s"] == pytest.approx(599, abs=2)
    assert late["s"] > soon["s"] * 1.2


def test_a_step_that_went_quiet_does_not_hold_the_estimate():
    """A parallel step that stopped reporting short of its total (it ended without saying so)
    while the others keep reporting is left out after a while, not waited on forever."""
    lines, end = parallel_run()
    lines = [ev for ev in lines if not (ev.get("step") == "check" and ev["done"] > 30)]
    now, pg = list(replay(lines))[-200]
    check = next(m for m in pg["milestones"] if m["name"] == "check")
    assert FC.running(check) and FC.quiet(check, pg["last_t"])
    e = FC.job(pg, now)
    assert e and 0.9 < e["s"] / (end - now) < 1.1


def test_text_shows_a_range_only_when_it_matters():
    fmt = lambda s: f"{round(s / 60)}m"  # noqa: E731
    assert FC.text({"s": 3600, "lo": 3590, "hi": 3620}, fmt) == "60m"
    assert FC.text({"s": 3600, "lo": 3000, "hi": 4200}, fmt) == "50m–70m"
    assert FC.text({"s": 3600, "lo": 3000, "hi": None}, fmt) == "60m"


# --------------------------------------------------------------------------- real jobs


def _report_parallel(n_workers=3, n=40, pause=0.15):
    """A job whose workers run side by side, each reporting its own step."""
    return [sys.executable, "-c",
            "import nodus, threading, time\n"
            f"nodus.steps(*[f'w{{i}}' for i in range({n_workers})], parallel=True)\n"
            "def work(i):\n"
            f"    for k in range({n} + 1):\n"
            "        nodus.progress(k, " f"{n}" ", step=f'w{i}')\n"
            f"        time.sleep({pause})\n"
            f"ts = [threading.Thread(target=work, args=(i,)) for i in range({n_workers})]\n"
            "[t.start() for t in ts]; [t.join() for t in ts]\n"
            "time.sleep(30)\n"]


@pytest.mark.parametrize("tier", TIERS)
def test_parallel_workers_show_as_steps(home, tier):
    with nodus.JobManager(home, project="par", tier=tier):
        j = nodus.submit(_report_parallel(), name="workers")
        st = Store(home)

        def view():
            r = cli("show", str(j), "--json", home=home, check=True)
            return json.loads(r.stdout)["progress"]

        assert wait_for(lambda: (view() or {}).get("parallel") and
                        sum(m["state"] == "running" for m in view()["milestones"]) == 3, 20)
        assert wait_for(lambda: (view() or {}).get("fraction") == 1.0, 30)
        pg = view()
        assert all(m["state"] == "succeeded" and m["ended_at"] for m in pg["milestones"])
        out = cli("show", str(j), home=home, check=True).stdout
        assert "w0" in out and "w2" in out
        api.cancel([j], st)


def test_parallel_steps_in_the_panel(store):
    """A running job whose steps run side by side gets one row per running step under it (no job
    number), each with its own estimate; the details list them on single lines."""
    from nodus.jobspec import submit_command

    lines, end = parallel_run()
    t0 = time.time() - 1500  # 1500 s into the run: three shards running, two done
    cut = [dict(ev, t=ev["t"] + t0) for ev in lines if ev["t"] < 1500]
    script = "import os, json, sys, time\np = os.environ['NODUS_PROGRESS']\n" \
             f"open(p, 'a').write(''.join(json.dumps(e) + '\\n' for e in {cut!r}))\ntime.sleep(60)\n"
    j = submit_command(store, [sys.executable, "-c", script], project="par", tier="detached")
    assert wait_for(lambda: ((MS.summary(store, j) or {}).get("parallel")), 20)

    async def steps(app, pilot):
        app.selected = f"j:{j}"
        app.refresh_view()
        await pilot.pause(0.4)
        rows = [k for k in app.row_keys if k.startswith(f"step:j:{j}|")]
        assert len(rows) == AT_ONCE, app.row_keys
        cells = [str(c) for c in app.query_one("#jobs").get_row_at(app.row_keys.index(rows[0]))]
        assert cells[1] == "" and "shard-" in cells[2] and "%" in cells[4] and cells[5], cells
        head = " ".join(str(c) for c in app.query_one("#jobs").get_row_at(app.row_keys.index(f"j:{j}")))
        assert "m" in head  # the job's own estimate
        details = str(app.query_one("#details").render())
        width = app.query_one("#details").size.width - 2
        assert all(len(x) <= width for x in details.splitlines() if x.startswith(("  ▸", "Progress"))), details
        assert "✓ 8 done" in details and "waiting" in details and "eta " in details
        # select a step row: the job's details stay
        app.query_one("#jobs").move_cursor(row=app.row_keys.index(rows[0]))
        await pilot.pause(0.2)
        assert app.selected == f"j:{j}"
    drive(store, steps, size=(130, 45))
    api.cancel([j], store)


def test_long_counts_never_wrap_in_the_details(store):
    """A step's line holds its bar, percentage and count on one line at any width."""
    from nodus.jobspec import submit_command

    j = submit_command(store, ["sh", "-c", 'nodus progress 9680002/9680002 -s a-rather-long-step-name; '
                               'nodus progress 5/9680002 -s mcB; sleep 30'],
                       project="wrap", tier="detached",
                       env=dict(__import__("os").environ))
    assert wait_for(lambda: len((MS.summary(store, j) or {}).get("milestones") or []) == 2, 20)
    for cols in (90, 120, 200):
        async def steps(app, pilot, cols=cols):
            app.selected = f"j:{j}"
            app.refresh_view()
            await pilot.pause(0.3)
            d = app.query_one("#details")
            text = str(d.render())
            lines = [x for x in text.splitlines() if x.startswith(("  ✓ ", "  ▸ "))]
            assert len(lines) == 2 and all(len(x) <= d.size.width - 2 for x in lines), (cols, text)
            assert "a-ra" in lines[0]  # the name stays readable; the count gives way first
            if cols >= 200:
                assert "9680002/9680002" in lines[0], text
        drive(store, steps, size=(cols, 40))
    api.cancel([j], store)


def test_the_scrolling_name_keeps_its_tree_lines_still():
    from rich.text import Text
    from nodus.tui import marquee

    t = Text("│ ├─  a-very-long-job-name-that-does-not-fit")
    frames = [marquee(t, 20, k).plain for k in range(0, 30, 3)]
    assert all(f.startswith("│ ├─  ") and len(f) == 20 for f in frames)
    assert len({f[6:] for f in frames}) > 5  # only the name moves
