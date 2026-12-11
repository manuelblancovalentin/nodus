"""Named resources: capacity, device allocation, time windows, close policies, validation."""

import json
import os
import time
from datetime import datetime, timedelta

import pytest

import nodus
from nodus import api
from nodus import states as S
from nodus import windows as W
from nodus.store import Store

from .conftest import TIERS, nodus as run_cli, wait_for


def iso(dt_s: float) -> str:
    return (datetime.now() + timedelta(seconds=dt_s)).isoformat(timespec="seconds")


def ts(s: str) -> float:
    return datetime.fromisoformat(s).timestamp()


# --------------------------------------------------------------------------- windows (pure)


def test_window_forms():
    thu = "2026-12-10"  # a Thursday
    ws = W.parse_all(["MO-FR 14:00-18:00"])
    assert W.state(ws, ts(f"{thu}T15:00")) == (True, ts(f"{thu}T18:00"))
    assert W.state(ws, ts(f"{thu}T19:00")) == (False, ts("2026-12-11T14:00"))
    assert W.state(ws, ts("2026-12-12T10:00")) == (False, ts("2026-12-14T14:00"))  # weekend -> Monday
    night = W.parse_all(["daily 22:00-06:00"])
    assert W.state(night, ts(f"{thu}T23:30")) == (True, ts("2026-12-11T06:00"))
    assert W.state(night, ts(f"{thu}T03:00")) == (True, ts(f"{thu}T06:00"))
    assert W.state(W.parse_all(["SA,SU"]), ts("2026-12-12T10:00")) == (True, ts("2026-12-14T00:00"))
    assert sorted(W.parse("FR-MO").days) == [0, 4, 5, 6]
    union = W.parse_all(["MO-FR 14:00-18:00", "daily 17:00-19:00"])
    assert W.state(union, ts(f"{thu}T15:00")) == (True, ts(f"{thu}T19:00"))  # overlapping windows merge
    assert W.state([], 0) == (True, None)
    for bad in ("XX 10:00-11:00", "MO 25:00-26:00", "a b c", "10:00-10:00", "2026-12-24T12:00..2026-12-24T08:00"):
        with pytest.raises(W.WindowError):
            W.parse(bad)


# --------------------------------------------------------------------------- capacity and devices


@pytest.mark.parametrize("tier", TIERS)
def test_devices_are_allocated_exclusively(home, tier, tmp_path):
    out = tmp_path / "out"
    out.mkdir()
    with nodus.JobManager(home, project="ml", tier=tier):
        nodus.add_resource("gpu", devices=[0, 1, 2], env="CUDA_VISIBLE_DEVICES")
        cmd = 'echo "$(date +%s.%N) start $CUDA_VISIBLE_DEVICES" >> {o}/{n}; sleep 0.8; echo "$(date +%s.%N) end" >> {o}/{n}'
        jobs = [nodus.submit(cmd.format(o=out, n=f"j{i}"), name=f"j{i}", needs={"gpu": k}, shell=True)
                for i, k in enumerate([2, 1, 2, 1])]
        assert jobs[2].state == S.WAITING and "gpu=2 (3/3 in use)" in jobs[2].queue
        assert jobs[0].alloc == {"gpu": {"n": 2, "devices": ["0", "1"]}}
        assert jobs[1].alloc["gpu"]["devices"] == ["2"]
        nodus.wait(jobs, timeout=60)
    spans = []
    for i in range(4):
        lines = (out / f"j{i}").read_text().split()
        spans.append((float(lines[0]), float(lines[3]), set(lines[2].split(","))))
    for a in range(4):
        for b in range(a + 1, 4):
            overlap = spans[a][0] < spans[b][1] and spans[b][0] < spans[a][1]
            assert not (overlap and spans[a][2] & spans[b][2]), (a, b, spans)
    assert [len(s[2]) for s in spans] == [2, 1, 2, 1]


def test_count_resource_priority_and_validation(home):
    with nodus.JobManager(home, project="hw", tier="detached"):
        nodus.add_resource("vivado", 1)
        a = nodus.submit(["sleep", "0.6"], needs="vivado")
        low = nodus.submit(["true"], needs={"vivado": 1}, name="low")
        high = nodus.submit(["true"], needs=["vivado=1"], name="high", priority=5)
        free = nodus.submit(["true"], name="free")  # needs nothing: not held up
        assert free.wait(timeout=20)["state"] == S.SUCCEEDED
        nodus.wait([a, low, high], timeout=30)
        assert high.status()["started"] < low.status()["started"]
        assert os.environ.get("NODUS_RESOURCE_VIVADO") is None
        for bad, msg in (({"fpga": 1}, "unknown resource 'fpga'"), ({"vivado": 2}, "capacity is 1"),
                         ("vivado=x", "bad need")):
            with pytest.raises(ValueError, match=msg):
                nodus.submit(["true"], needs=bad)
        with pytest.raises(ValueError, match="time-limit"):
            nodus.submit(["true"], needs="vivado", within_window=True)
        with pytest.raises(ValueError, match="task 'x'"):
            nodus.flow({"name": "f", "task": [{"name": "x", "cmd": "true", "needs": {"nope": 1}}]})
        assert not [j for j in nodus.jobs() if j.spec.get("name") == "f"]  # nothing created


# --------------------------------------------------------------------------- windows in admission


def test_job_waits_for_window_and_starts_when_it_opens(home):
    with nodus.JobManager(home, project="hil", tier="detached"):
        nodus.add_resource("board", 1, windows=[f"{iso(3)}..{iso(60)}"])
        j = nodus.submit(["true"], needs="board", name="flash")
        assert j.state == S.WAITING and "board window closed; opens" in j.queue
        # nobody ticks by hand: the scheduled tick at the window's opening starts it
        st = Store(home)
        assert wait_for(lambda: st.db.execute("SELECT state FROM jobs WHERE id=?", (int(j),)).fetchone()[0]
                        == S.SUCCEEDED, 20)


def test_within_window_waits_for_one_long_enough(home):
    with nodus.JobManager(home, project="hil", tier="detached"):
        nodus.add_resource("board", 1, windows=[f"{iso(-5)}..{iso(4)}", f"{iso(6)}..{iso(120)}"])
        j = nodus.submit(["true"], needs="board", within_window=True, time_limit="30s")
        assert "would not finish before the board window closes" in j.queue
        assert j.wait(timeout=30)["state"] == S.SUCCEEDED
        assert j.status()["started"] >= time.time() - 30


@pytest.mark.parametrize("policy", ["stop", "warn"])
def test_window_close_policy(home, policy):
    with nodus.JobManager(home, project="hil", tier="detached"):
        nodus.add_resource("board", 1, windows=[f"{iso(-5)}..{iso(3)}"], on_close=policy)
        j = nodus.submit(["sleep", "8"], needs="board", grace=1)
        assert j.state in S.LAUNCHED
        if policy == "stop":
            res = j.wait(timeout=30)
            assert res["state"] == S.CANCELLED and res["termination"] == "stopped_by_policy"
            assert "board window closed" in res["evidence"][0]
            assert api.exit_code_for(res) == 122
        else:
            st = Store(home)
            assert wait_for(lambda: any(e["type"] == "window_closed" for e in st.events(int(j))), 15)
            assert j.state == S.RUNNING
            res = j.wait(timeout=30)
            assert res["state"] == S.SUCCEEDED and any("still running when the board window" in e for e in res["evidence"])


# --------------------------------------------------------------------------- CLI, rerun, misc


def test_cli_resource_commands_and_rerun(home, tmp_path):
    run_cli("resource", "add", "gpu", "--devices", "a,b", "--env", "CUDA_VISIBLE_DEVICES", home=home, check=True)
    run_cli("resource", "add", "lab", "1", "--window", "MO-FR 09:00-17:00", "--on-close", "stop", home=home, check=True)
    rows = {r["name"]: r for r in json.loads(run_cli("resource", "--json", home=home).stdout)}
    assert rows["gpu"]["capacity"] == 2 and rows["gpu"]["devices"] == ["a", "b"]
    assert rows["lab"]["windows"] == ["MO-FR 09:00-17:00"] and rows["lab"]["on_close"] == "stop"
    assert run_cli("resource", "add", "lab", "1", "--window", "XX", home=home).returncode == 2
    run_cli("resource", "window", "lab", "--clear", home=home, check=True)
    assert json.loads(run_cli("resource", "--json", home=home).stdout)[1]["windows"] == []
    run_cli("submit", "-p", "c", "-n", "g", "--needs", "gpu=2", "--", "sh", "-c", "echo $CUDA_VISIBLE_DEVICES",
            home=home, check=True)
    assert run_cli("wait", "@c/g", home=home).returncode == 0
    assert run_cli("logs", "@c/g", home=home).stdout.strip() == "a,b"
    assert "gpu=2 (devices a,b)" in run_cli("show", "@c/g", home=home).stdout
    assert "count your own jobs only" in run_cli("resource", home=home).stdout  # not shared between users
    run_cli("submit", "-p", "c", "-n", "hog", "--needs", "gpu", "--", "sleep", "20", home=home, check=True)
    st = Store(home)
    gid = st.resolve_ref("@c/g", None)[0]
    assert api.rerun(gid, st)["state"] == S.WAITING  # a rerun waits for the GPUs like a new job
    assert "gpu=2 (1/2 in use)" in st.db.execute("SELECT queue FROM jobs WHERE id=?", (gid,)).fetchone()["queue"]
    api.cancel(st.resolve_ref("@c/hog", None), st)
    assert api.wait([gid], st, timeout=30)[gid]["state"] == S.SUCCEEDED and st.attempts(gid) == [1, 2]
    run_cli("resource", "rm", "lab", home=home, check=True)
    assert [r["name"] for r in json.loads(run_cli("resource", "--json", home=home).stdout)] == ["gpu"]
    assert run_cli("submit", "--needs", "lab", "--", "true", home=home).returncode == 2


def test_scheduled_tick_never_recreates_a_deleted_store(tmp_path):
    gone = tmp_path / "gone"
    assert run_cli("--home", str(gone), "tick", "--quiet").returncode == 0
    assert not gone.exists()
