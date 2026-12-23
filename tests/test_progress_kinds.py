"""Progress for jobs without an end (issue #4): states, cycles, heartbeats and stalls, gauges, the
primary kind, the state() and stalled() conditions, and compatibility with 0.3.0 readers."""

import json
import os
import sys
import time

import pytest

from nodus import blinded
from nodus import conditions as C
from nodus import milestones as MS
from nodus import states as S
from nodus.jobspec import SubmitError, submit_command
from nodus.scheduler import tick
from nodus.store import JOB_SCHEMA, job_schema

from .compat import milestones_0_3_0 as OLD
from .conftest import TIERS, nodus as cli, wait_for

NEW_LINES = [
    "state=fetching", "cycle", "cycle=1234", "beat", "gauge queue=42",
    '{"state": "idle", "t": 1}', '{"cycle": 1, "t": 2}', '{"cycles": 7, "t": 3}', '{"beat": 1, "t": 4}',
    '{"gauge": "queue", "value": 42, "t": 5}', '{"primary": "state", "t": 6}',
]
OLD_LINES = ['{"steps": ["prep", "train"], "t": 0}', "prep 0.5", "train 3/10", "state 3/10", "42%"]


def fold(mod, lines, mtime=None):
    st = mod.new_state()
    for line in lines:
        ev = mod.parse_line(line)
        if ev is not None:
            mod.apply(st, ev, mtime) if mod is MS else mod.apply(st, ev)
    return st


def sub(store, cmd, when=None, tier="detached", **kw):
    return submit_command(store, cmd, tier=tier, project="kinds", when=[when] if when else [], **kw)


def script(text):
    return ["/bin/sh", "-c", text]


# --------------------------------------------------------------------------- compatibility


def test_0_3_0_ignores_every_new_line():
    """Jobs on one store may be read by an older nodus for a while: the new kinds must neither break
    0.3.0 nor be misread by it as progress (the reason for the key=value text forms)."""
    for line in NEW_LINES:
        ev = OLD.parse_line(line)
        st = OLD.new_state()
        if ev is not None:
            OLD.apply(st, ev)
        assert st["milestones"] == [] and st["checks"] == [] and OLD.overall(st) is None, line
    mixed = OLD_LINES[:2] + NEW_LINES + OLD_LINES[2:]
    old_only, old_mixed = fold(OLD, OLD_LINES), fold(OLD, mixed)
    assert old_mixed["milestones"] == old_only["milestones"]
    assert OLD.overall(old_mixed) == OLD.overall(old_only)


def test_old_lines_keep_their_meaning():
    st, old = fold(MS, OLD_LINES), fold(OLD, OLD_LINES)
    keys = set(old["milestones"][0])  # 0.4.0 keeps more per step (its history, for the estimates)
    assert [{k: m[k] for k in keys} for m in st["milestones"]] == old["milestones"]
    assert st["current"] == old["current"] == "state" and not st["parallel"]
    assert st["state"] is None  # "state 3/10" is a milestone called state, as before
    assert MS.overall(st) == MS.overall(fold(OLD, OLD_LINES))


def test_blinded_0_3_0_counts_nothing_new(tmp_path):
    """0.3.0's blinded view folds the same file with the same parser: no progress from new lines."""
    p = tmp_path / "progress.jsonl"
    p.write_text("\n".join(NEW_LINES) + "\n")
    st = fold(OLD, p.read_text().splitlines())
    assert OLD.overall(st) is None and not st["milestones"]


# --------------------------------------------------------------------------- folding


def test_states_repeat_and_keep_time_in_state():
    st = fold(MS, ['{"state": "idle", "t": 10}', '{"state": "busy", "t": 12}', '{"state": "busy", "t": 13}',
                   '{"state": "idle", "t": 20}', '{"state": "busy", "t": 22}', '{"state": "idle", "t": 30}'])
    s = st["state"]
    assert s["name"] == "idle" and s["since"] == 30 and s["count"] == 5
    assert s["entered"] == ["idle", "busy"]
    assert [n for _, n in s["changes"]] == ["idle", "busy", "idle", "busy", "idle"]
    assert MS.state_text(s, 42.0) == "idle 12s"
    assert MS.overall(st) is None  # a state is never a fraction


def test_cycles_count_duration_and_rate():
    st = fold(MS, [f'{{"cycle": 1, "t": {t}}}' for t in (0, 10, 20, 50)])
    cy = st["cycles"]
    assert cy["count"] == 4 and cy["last_s"] == 30 and cy["durations"] == [10, 10, 30]
    assert MS.cycles_text(cy) == "cycle 4 · 30s · 216/h"
    st = fold(MS, ['{"cycles": 1234, "t": 1}', "cycle"])
    assert st["cycles"]["count"] == 1235
    assert MS.cycles_text(fold(MS, ['{"cycles": 1234567}'])["cycles"]) == "cycle 1,234,567"


def test_gauges_go_up_and_down_without_an_estimate():
    st = fold(MS, ['{"gauge": "queue", "value": 5, "t": 1}', '{"gauge": "queue", "value": 40, "t": 2}',
                   "gauge queue=2"], mtime=3.0)
    g = st["gauges"]["queue"]
    assert (g["value"], g["min"], g["max"]) == (2.0, 2.0, 40.0)
    assert MS.overall(st) is None and MS.eta(st, MS.overall(st), 0.0, 1000.0) is None


def test_primary_is_declared_or_the_first_kind_reported():
    assert MS.primary_of(fold(MS, ['{"gauge": "q", "value": 1}', "0.5", "state=x"])) == "q"
    assert MS.primary_of(fold(MS, ["0.5", "state=x"])) == "progress"
    st = fold(MS, ["0.5", "state=x", '{"primary": "state"}'])
    assert MS.primary_of(st) == "state"
    assert MS.primary_of(fold(MS, ["0.5", '{"primary": "nothing-reported"}'])) == "progress"


def test_one_job_reports_every_kind_and_json_has_them_all():
    lines = ['{"progress": 0.4, "t": 1}', '{"state": "busy", "t": 2}', '{"gauge": "queue", "value": 3, "t": 3}',
             '{"beat": 1, "t": 4}', '{"cycle": 1, "t": 5}', '{"primary": "state", "t": 5}']
    st = fold(MS, lines)
    pg = {"fraction": MS.overall(st), "milestones": [], "message": None, "checks": [], "updated": 5,
          "state": st["state"], "cycles": st["cycles"], "gauges": st["gauges"], "primary": MS.primary_of(st),
          "first_t": st["first_t"], "last_t": st["last_t"], "max_gap": st["max_gap"]}
    js = MS.as_json(pg, S.RUNNING, 0.0, 6.0, stall_after=60)
    assert js["fraction"] == 0.4 and js["primary"] == "state"
    assert js["state"]["name"] == "busy" and js["cycles"]["count"] == 1 and js["gauges"]["queue"]["value"] == 3
    assert js["last_activity_at"] == 5 and js["stalled"] is None
    assert MS.primary_text(pg, 6.0) == "busy 4.0s"


# --------------------------------------------------------------------------- stalls


def test_stalled_now_and_at_some_point():
    pg = {"first_t": 10.0, "last_t": 20.0, "max_gap": None}
    assert MS.stall(pg, 30, 0.0, 49.0, True) is None
    s = MS.stall(pg, 30, 0.0, 65.0, True)
    assert s["since"] == 50.0 and s["silent_s"] == 45.0
    assert MS.stall(pg, 30, 0.0, 65.0, False) is None          # not running: no stall
    assert MS.stall(None, 30, 0.0, 65.0, True)["since"] == 30.0  # silent since it started
    assert not MS.has_stalled(pg, 30, 0.0, None, 45.0)
    assert MS.has_stalled(pg, 30, 0.0, None, 51.0)               # silent now
    assert MS.has_stalled({"first_t": 40.0, "last_t": 41.0, "max_gap": None}, 30, 0.0, 41.5, 99.0)  # before the first
    assert MS.has_stalled({"first_t": 1.0, "last_t": 90.0, "max_gap": (35.0, 50.0)}, 30, 0.0, 91.0, 99.0)  # over, still counts
    assert not MS.has_stalled({"first_t": 1.0, "last_t": 90.0, "max_gap": (5.0, 50.0)}, 30, 0.0, 91.0, 999.0)
    assert not MS.has_stalled(pg, None, 0.0, None, 999.0)        # no --stall-after: never


def test_untimed_lines_do_not_invent_silences():
    """echo lines carry no time: read again from scratch they all get the file's time, which must
    not look like a long silence after the start or between lines."""
    st = fold(MS, ["state=a", "cycle", "state=b"], mtime=500.0)
    assert st["first_t"] is None and st["last_t"] == 500.0 and st["max_gap"] is None
    pg = {"first_t": st["first_t"], "last_t": st["last_t"], "max_gap": st["max_gap"], "early_untimed": True}
    assert not MS.has_stalled(pg, 30, 0.0, None, 510.0)
    st = fold(MS, ["beat", '{"beat": 1, "t": 600}'], mtime=601.0)
    assert st["early_untimed"] and st["first_t"] == 600
    assert not MS.has_stalled(dict(st), 30, 0.0, None, 605.0)


# --------------------------------------------------------------------------- the language


def look(states, happened=()):
    f = lambda j: states[j]  # noqa: E731
    f.progress = lambda j, a: (j, a.func, a.name) in happened
    return f


@pytest.mark.parametrize("state,happened,value", [
    (S.WAITING, False, None), (S.RUNNING, False, None), (S.RUNNING, True, True),
    (S.SUCCEEDED, True, True), (S.SUCCEEDED, False, False), (S.FAILED, False, False),
])
def test_state_and_stalled_are_has_happened_terms(state, happened, value):
    for text, key in (('state(1, "ready")', (1, "state", "ready")), ("stalled(1)", (1, "stalled", ""))):
        lk = look({1: (state, state != S.WAITING)}, {key} if happened else set())
        assert C.evaluate(C.parse(text), lk) is value


def test_parse_unparse_and_resolve_keep_the_kind():
    node = C.parse('state(server, "ready") && !stalled(worker) || check(x, "ok")')
    r = C.resolve(node, lambda ref: {"server": [3], "worker": [4], "x": [5]}[ref])
    assert C.unparse(r) == '(state(3, "ready") && !stalled(4)) || check(5, "ok")'
    assert C.unparse(C.parse(C.unparse(r))) == C.unparse(r)
    assert [a.func for a in C.progress_atoms(r)] == ["state", "stalled", "check"]
    assert C.pretty(r, label=lambda i: f"job{i}") == '(state(job3, "ready") && !stalled(job4)) || check(job5, "ok")'


@pytest.mark.parametrize("text", ['state(1)', 'state(1, )', 'stalled()', 'stalled(1, "x")'])
def test_malformed_terms_are_refused(text):
    with pytest.raises(C.ConditionError):
        C.parse(text)


def test_not_happening_skips_rather_than_blames():
    lk = look({1: (S.SUCCEEDED, True)})
    assert not C.blames_failure(C.parse('state(1, "ready")'), lk)
    assert not C.blames_failure(C.parse("stalled(1)"), lk)


def test_job_schema_4_only_for_the_new_terms():
    assert JOB_SCHEMA == 4
    assert job_schema({"when": 'state(3, "ready")'}) == 4
    assert job_schema({"when": "stalled(3) || ok(2)"}) == 4
    assert job_schema({"when": 'check(3, "ready")'}) == 3
    assert job_schema({"when": "ok(2)"}) < 3


# --------------------------------------------------------------------------- with real jobs


def test_stalled_needs_a_stall_after(store):
    j = sub(store, ["sleep", "30"])
    with pytest.raises(SubmitError, match="stall-after"):
        sub(store, ["true"], when=f"stalled({j})")
    w = sub(store, ["sleep", "30"], stall_after="10m")
    assert store.spec(w)["stall_after"] == 600
    sub(store, ["true"], when=f"stalled({w})")
    with pytest.raises(SubmitError):
        sub(store, ["true"], stall_after="0s")
    from nodus import api
    api.cancel([j, w], store)


def test_stall_after_in_a_flow(store):
    from nodus.jobspec import submit_flow
    flow = """
[[task]]
name = "worker"
cmd = ["sleep", "30"]
stall_after = "5m"

[[task]]
name = "alarm"
cmd = ["true"]
when = "stalled(worker)"
"""
    fid = submit_flow(store, flow, project="kinds", tier="detached")
    tasks = {r["key"]: r["id"] for r in store.db.execute("SELECT id, key FROM jobs WHERE parent=?", (fid,))}
    assert store.spec(tasks["worker"])["stall_after"] == 300
    with pytest.raises(SubmitError, match="stall-after"):
        submit_flow(store, flow.replace('stall_after = "5m"\n', ""), project="kinds", tier="detached")
    from nodus import api
    api.cancel([fid], store)


@pytest.mark.parametrize("tier", TIERS)
def test_a_client_starts_once_the_server_is_ready(store, tier):
    """Released once, even though the server only passes through ready; a dependent on a state it
    never enters is skipped when the server ends."""
    server = sub(store, script(
        'nodus progress --state starting; sleep 1; echo "state=ready" >> "$NODUS_PROGRESS"; '
        "sleep 0.3; nodus progress --state serving; sleep 2"), tier=tier)
    client = sub(store, ["true"], when=f'state({server}, "ready")', tier=tier)
    never = sub(store, ["true"], when=f'state({server}, "broken")', tier=tier)
    assert wait_for(lambda: store.refresh(client)["state"] == S.SUCCEEDED, 40)
    assert store.refresh(server)["state"] in S.LAUNCHED  # released while the server still runs
    assert wait_for(lambda: store.refresh(never)["state"] == S.SKIPPED, 40)
    assert store.refresh(server)["state"] == S.SUCCEEDED
    shown = cli("show", str(client), home=store.home, check=True).stdout
    assert 'state(' in shown and '"ready")✓' in shown


@pytest.mark.parametrize("tier", TIERS)
def test_a_hang_is_shown_and_releases_its_alarm(store, tier):
    """Beats every 0.3 s, then silence while the process stays alive: stalled after the limit,
    stalled() releases its dependent, and it shows plain running again once beats resume."""
    worker = sub(store, script(
        "for i in 1 2 3; do nodus progress --beat; sleep 0.3; done; sleep 5; "
        "for i in 1 2 3 4 5 6; do nodus progress --beat; sleep 0.3; done"), tier=tier, stall_after="2s")
    alarm = sub(store, ["true"], when=f"stalled({worker})", tier=tier)
    quiet = sub(store, ["true"], when=f"stalled({sub(store, ['true'], tier=tier, stall_after='1h')})", tier=tier)
    assert wait_for(lambda: "stalled" in cli("ls", home=store.home, check=True).stdout, 20)
    js = json.loads(cli("show", str(worker), "--json", home=store.home, check=True).stdout)
    assert js["progress"]["stalled"]["limit_s"] == 2
    assert wait_for(lambda: store.refresh(alarm)["state"] == S.SUCCEEDED, 20)
    assert store.refresh(worker)["state"] in S.LAUNCHED  # never stopped or failed for it
    assert wait_for(lambda: "stalled" not in cli("show", str(worker), home=store.home, check=True).stdout, 20)
    assert wait_for(lambda: store.refresh(worker)["state"] == S.SUCCEEDED, 30)
    assert wait_for(lambda: store.refresh(quiet)["state"] == S.SKIPPED, 20)


def test_a_silent_job_with_no_reports_still_stalls(store):
    j = sub(store, ["sleep", "30"], stall_after="1s")
    assert wait_for(lambda: store.refresh(j)["state"] == S.RUNNING, 15)
    time.sleep(1.5)
    js = json.loads(cli("ls", "--json", home=store.home, check=True).stdout)
    row = next(r for r in js if r["id"] == j)
    assert row["progress"]["stalled"]["silent_s"] >= 1
    from nodus import api
    api.cancel([j], store)


def test_cli_and_views(store):
    j = sub(store, script(
        "nodus progress --state idle --cycle --gauge queue=5 && nodus progress --cycle --gauge queue=40 "
        "&& nodus progress --state fetching && nodus progress --cycle 99 && sleep 30"), stall_after="1h")
    assert wait_for(lambda: (MS.summary(store, j) or {}).get("cycles", {}) and
                    MS.summary(store, j)["cycles"]["count"] == 99 and MS.summary(store, j)["state"]["name"] == "fetching", 20)
    ls = cli("ls", home=store.home, check=True).stdout
    assert "fetching" in ls and "stalled" not in ls
    show = cli("show", str(j), home=store.home, check=True).stdout
    assert "state      fetching" in show and "idle → fetching" in show
    assert "cycles     cycle 99" in show and "gauge      queue 40   (min 5, max 40)" in show
    js = json.loads(cli("show", str(j), "--json", home=store.home, check=True).stdout)["progress"]
    assert js["primary"] == "state" and js["cycles"]["count"] == 99 and js["gauges"]["queue"]["max"] == 40
    # progress-only: state names show, like step names
    po = cli("--progress-only", "show", str(j), home=store.home, check=True).stdout
    assert "fetching" in po and "queue 40" in po
    # blinded: numbers only
    rows = blinded.view(store.home)
    row = next(r for r in rows if r["cycles"] is not None)
    assert row["cycles"] == 99 and set(row) == set(blinded.FIELDS)
    text = blinded.render(rows, time.time())
    assert "99 cycles" in text and "fetching" not in text and "queue" not in text
    from nodus import api
    api.cancel([j], store)


def test_cli_rejects_bad_reports(store, monkeypatch, tmp_path):
    p = tmp_path / "progress.jsonl"
    monkeypatch.setenv("NODUS_PROGRESS", str(p))
    for args in (["--gauge", "queue"], ["--gauge", "=3"], ["--cycle", "x"], ["--cycle", "-2"],
                 ["--state", "x", "--check", "c", "--result", "pass"]):
        assert cli("progress", *args).returncode != 0, args
    assert not p.exists()
    cli("progress", "--state", "busy", "--cycle", "--gauge", "q=1", "--beat", check=True)
    lines = [json.loads(x) for x in p.read_text().splitlines()]
    assert [sorted(k for k in x if k != "t") for x in lines] == [["state"], ["cycle"], ["gauge", "value"], ["beat"]]
    assert len({x["t"] for x in lines}) == 1


def test_python_helpers(tmp_path, monkeypatch):
    import nodus

    assert nodus.state("x") is False  # outside a job: nothing
    p = tmp_path / "progress.jsonl"
    monkeypatch.setenv("NODUS_PROGRESS", str(p))
    nodus.state("busy")
    nodus.cycle()
    nodus.cycle(10)
    nodus.beat()
    nodus.gauge("queue", 4)
    with pytest.raises(ValueError):
        nodus.gauge("queue", "many")
    st = MS.Reader().read(str(p))
    assert st["state"]["name"] == "busy" and st["cycles"]["count"] == 10 and st["gauges"]["queue"]["value"] == 4
    assert st["beats"] == 1


def test_python_conditions(store):
    import nodus
    from nodus.session import Job

    w = Job(sub(store, ["sleep", "30"], stall_after="1h"), store)
    assert C.unparse((w.entered("ready") & ~w.stalled).node) == f'state({w}, "ready") && !stalled({w})'
    assert callable(nodus.state) and callable(nodus.gauge)
    from nodus import api
    api.cancel([int(w)], store)


def test_a_waiting_job_makes_the_writer_tick_and_the_scheduler_look_again(store):
    server = sub(store, ["sleep", "30"])
    assert wait_for(lambda: store.refresh(server)["state"] == S.RUNNING, 15)
    client = sub(store, ["true"], when=f'state({server}, "ready")')
    tick(store)
    watch = json.load(open(os.path.join(store.home, MS.WATCH_FILE)))
    assert watch["jobs"] == [server]
    timers = json.load(open(os.path.join(store.home, "timers.json")))["at"]
    assert any(time.time() < t <= time.time() + C.PROGRESS_EVERY + 1 for t in timers)
    path = os.path.join(store.attempt_dir(server, store.attempts(server)[-1]), MS.FILE)
    env = dict(os.environ, NODUS_PROGRESS=path)
    import subprocess
    subprocess.run([sys.executable, "-m", "nodus.cli", "progress", "--state", "ready"], env=env, check=True)
    assert wait_for(lambda: store.refresh(client)["state"] == S.SUCCEEDED, 10)  # well before the next look
    from nodus import api
    api.cancel([server], store)
    tick(store)
    assert json.load(open(os.path.join(store.home, MS.WATCH_FILE)))["jobs"] == []
