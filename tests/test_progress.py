"""Progress and milestones: the file format, folding, helpers, and display (CLI and panel)."""

import asyncio
import json
import os
import sys

import pytest

import nodus
from nodus import milestones as MS
from nodus import states as S
from nodus.store import Store

from .conftest import TIERS, nodus as run_cli, wait_for

PY = sys.executable


def fold(*lines):
    st = MS.new_state()
    for line in lines:
        ev = MS.parse_line(line) if isinstance(line, str) else line
        if ev is not None:
            MS.apply(st, ev)
    return st


# --------------------------------------------------------------------------- the model (pure)


def test_single_implicit_milestone():
    st = fold("0.25", '{"progress": 0.5}')
    assert [m["name"] for m in st["milestones"]] == [""] and MS.overall(st) == 0.5
    st = fold('{"done": 3, "total": 10}', '{"done": 4}')  # total is kept
    assert MS.overall(st) == 0.4 and MS.count_text(st["milestones"][0]) == "4/10"
    assert fold("42%")["milestones"][0]["fraction"] == pytest.approx(0.42)
    assert MS.overall(fold('{"done": 7}')) is None  # no total: not measurable
    assert MS.overall(fold("not progress", "{bad json", "[1]", "")) is None


def test_milestones_declared_closed_and_weighted():
    st = fold('{"steps": ["prep", "train", "eval"]}', "prep 10/10", "train 2/10")
    assert [m["name"] for m in st["milestones"]] == ["prep", "train", "eval"]
    assert st["current"] == "train" and st["milestones"][0]["closed"]
    assert MS.overall(st) == pytest.approx((1 + 0.2 + 0) / 3)
    st = fold("prep 3/10", "train 0.5")  # prep moved on short of its total: counts as complete
    assert st["milestones"][0]["closed"] and MS.fraction(st["milestones"][0]) == 0.3
    assert MS.overall(st) == pytest.approx(0.75)
    st = fold({"steps": [{"name": "load", "weight": 1}, {"name": "train", "weight": 3}]}, "load 100%", "train 0.5")
    assert MS.overall(st) == pytest.approx((1 + 1.5) / 4)
    st = fold('{"steps": ["a", "b"]}', "0.5")  # unnamed line before any step: the first declared one
    assert st["current"] == "a" and len(st["milestones"]) == 2
    st = fold("0.3", "named 0.1")  # the implicit milestone had data: it stays, closed
    assert [m["name"] for m in st["milestones"]] == ["", "named"]
    st = fold('{"message": "warming up"}')
    assert st["milestones"][0]["message"] == "warming up"


def test_reader_is_incremental_and_follows_replacement(tmp_path):
    p = tmp_path / "progress.jsonl"
    r = MS.Reader()
    assert r.read(str(p)) is None
    p.write_text("1/4\n2/")
    assert MS.overall(r.read(str(p))) == 0.25  # the partial line waits
    with open(p, "a") as f:
        f.write("4\n")
    assert MS.overall(r.read(str(p))) == 0.5
    p.unlink()
    p.write_text("0.9\n")  # a new file (another inode): start over
    assert MS.overall(r.read(str(p))) == 0.9


def test_bar_segments():
    def text(segs):
        return "".join(t for t, _ in segs)
    for f in (0, 0.01, 0.33, 0.5, 0.99, 1):
        assert len(text(MS.bar_segments(f, 10))) == 10
    assert MS.bar_segments(1, 10, "succeeded") == [("━" * 10, MS.STYLE["succeeded"])]
    assert text(MS.bar_segments(0.55, 10))[5] == "╸"
    assert len(text(MS.bar_segments(None, 10, "running", now=1.0))) == 10


# --------------------------------------------------------------------------- jobs reporting


@pytest.mark.parametrize("tier", TIERS)
def test_job_reports_through_every_interface(home, tier, tmp_path):
    script = tmp_path / "work.py"
    script.write_text(
        "import os, subprocess, sys, nodus\n"
        "nodus.steps('a', 'b', c=2)\n"
        "for _ in nodus.track(range(5), step='a'): pass\n"
        "subprocess.run([sys.executable, '-m', 'nodus.cli', 'progress', '3/4', '--step', 'b', '-m', 'half'], check=True)\n"
        "open(os.environ['NODUS_PROGRESS'], 'a').write('c 25%\\n')\n"
        "print(os.environ['NODUS_JOB'], os.environ['NODUS_ATTEMPT'], flush=True)\n"
        "import time; time.sleep(30)\n")
    with nodus.JobManager(home, project="pg", tier=tier):
        j = nodus.submit([PY, str(script)], name="work")
        st = Store(home)
        assert wait_for(lambda: (MS.summary(st, int(j)) or {}).get("milestones", [{}])[-1].get("fraction") == 0.25, 20)
        pg = MS.summary(st, int(j))
        assert [(m["name"], m["fraction"], m["count"], m["closed"]) for m in pg["milestones"]] == [
            ("a", 1.0, "5/5", True), ("b", 0.75, "3/4", True), ("c", 0.25, "", False)]
        assert pg["fraction"] == pytest.approx((1 + 1 + 0.5) / 4)
        out = run_cli("show", "@pg/work", home=home).stdout
        assert "progress" in out and "✓ a" in out and "▸ c" in out
        assert "PROGRESS" in run_cli("ls", home=home).stdout
        assert run_cli("progress", "0.9", "--job", "@pg/work", home=home).returncode == 0
        assert wait_for(lambda: MS.summary(st, int(j))["milestones"][-1]["fraction"] == 0.9, 10)
        j.cancel()
        j.wait(timeout=30)
        assert j.logs().split() == [str(int(j)), "1"]


def test_progress_file_is_per_attempt_and_never_inherited(home):
    with nodus.JobManager(home, project="pg", tier="detached"):
        # a job that submits another: the child gets its own file, not the parent's
        parent = nodus.submit([PY, "-c", "import nodus, os\nnodus.progress(0.5)\n"
                               "c = nodus.submit(['sh', '-c', 'echo 0.1 >> $NODUS_PROGRESS'], name='child', project='pg')\n"
                               "c.wait(timeout=20)\n"], name="parent")
        assert parent.wait(timeout=30)["state"] == S.SUCCEEDED
        st = Store(home)
        child = nodus.job("child")
        assert MS.summary(st, int(parent))["milestones"][0]["fraction"] == 0.5
        assert MS.summary(st, int(child))["fraction"] == 1.0  # succeeded: complete
        assert MS.for_job(st, int(child))["milestones"][0]["fraction"] == 0.1
        child.rerun()
        child.wait(timeout=20)
        assert MS.for_job(st, int(child))["lines"] == 1  # a fresh file for attempt 2


def test_outside_nodus_the_helpers_do_nothing(monkeypatch, home):
    monkeypatch.delenv("NODUS_PROGRESS", raising=False)
    assert nodus.progress(0.5) is False and nodus.steps("a") is False
    assert list(nodus.track([1, 2])) == [1, 2]
    r = run_cli("progress", "0.5", home=home)
    assert r.returncode == 2 and "not inside a nodus job" in r.stderr


def test_cli_progress_validation(home, tmp_path):
    env_file = tmp_path / "p.jsonl"
    env = dict(os.environ, NODUS_PROGRESS=str(env_file), NODUS_HOME=home)
    import subprocess
    def run(*a):
        return subprocess.run([PY, "-m", "nodus.cli", "progress", *a], env=env, capture_output=True, text=True)
    assert run("abc").returncode == 2
    assert run().returncode == 2
    assert run("--steps", "x", "y").returncode == 0 and run("2/5", "-s", "x").returncode == 0
    lines = [json.loads(x) for x in env_file.read_text().splitlines()]
    assert lines[0]["steps"] == ["x", "y"] and lines[1]["done"] == 2 and lines[1]["step"] == "x"


def test_flow_progress_counts_tasks(home):
    flow = {"name": "f", "task": [
        {"name": "a", "cmd": "true"},
        {"name": "b", "cmd": "echo 0.5 >> $NODUS_PROGRESS; sleep 30", "shell": True, "after": ["a"]},
        {"name": "c", "cmd": "true", "when": "failed(a)"}]}  # skipped: not counted
    with nodus.JobManager(home, project="pg", tier="detached"):
        f = nodus.flow(flow)
        st = Store(home)
        assert wait_for(lambda: (MS.summary(st, int(f)) or {}).get("fraction") == 0.75, 20)
        assert [m["name"] for m in MS.summary(st, int(f))["milestones"]] == ["a", "b"]
        f.cancel()
        f.wait(timeout=30)


def test_panel_shows_bars_and_milestones(home):
    from nodus.tui import NodusApp

    with nodus.JobManager(home, project="pg", tier="detached"):
        j = nodus.submit([PY, "-c", "import nodus, time\nnodus.steps('load', 'train')\n"
                          "nodus.progress(1, step='load')\nnodus.progress(3, 10, step='train', message='epoch 3')\n"
                          "time.sleep(30)"], name="bars")
        st = Store(home)
        assert wait_for(lambda: MS.summary(st, int(j)) and len(MS.summary(st, int(j))["milestones"]) == 2, 20)
        out = {}

        async def main():
            app = NodusApp(st, interval=0.3)
            async with app.run_test(size=(180, 45)) as pilot:
                await pilot.pause(0.8)
                out["cell"] = str(app.row_cells[f"j:{int(j)}"][4])
                out["details"] = str(app.details_text())

        asyncio.run(main())
        assert "65%" in out["cell"] and "train 3/10" in out["cell"] and "━" in out["cell"]
        assert "Progress" in out["details"] and "epoch 3" in out["details"]
        assert "load" in out["details"] and "30% 3/10" in out["details"]
        j.cancel()
        j.wait(timeout=30)
