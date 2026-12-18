"""delay(E, D) in launch conditions: E must have been true for D. Each delay keeps its own clock,
recorded in the job's events, so delays combine like any other term (&& waits for the last, ||
takes the first), a restart continues a countdown, and no job sleeps while one runs."""

import time

import pytest

import nodus
from nodus import conditions as C
from nodus import states as S
from nodus.jobspec import SubmitError, submit_command
from nodus.scheduler import tick
from nodus.store import JOB_SCHEMA, Store

from .conftest import TIERS, nodus as cli, wait_for

OK = ("succeeded", True)
RUNNING = ("running", True)
FAILED = ("failed", True)


def ev(text, states, now, clock):
    return C.evaluate(C.parse(text, now=0), lambda j: states[j], now=now, clock=clock)


# --------------------------------------------------------------------------- the language


@pytest.mark.parametrize("text,canonical", [
    ('delay(ok(1), "60s")', "delay(ok(1), 1m)"),
    ("delay(ok(1),5m)", "delay(ok(1), 5m)"),
    ("delay(ok(1) && ok(2), '1h30m')", "delay(ok(1) && ok(2), 1h30m)"),
    ('delay(delay(ok(1), "1m"), "2 hours")', "delay(delay(ok(1), 1m), 2h)"),
    ("!delay(ok(1), 90)", "!delay(ok(1), 1m30s)"),
    ('delay(ok(1), "1-00:00:00")', "delay(ok(1), 1d)"),
])
def test_delays_parse_and_round_trip(text, canonical):
    node = C.parse(text, now=0)
    assert C.unparse(node) == canonical and C.parse(canonical, now=0) == node


@pytest.mark.parametrize("text,why", [
    ("delay(ok(1))", "takes a condition and a duration"),
    ("delay(ok(1), soon)", "invalid duration"),
    ("delay(ok(1), )", "needs a duration"),
    ("delay(, 5m)", "unknown term"),
])
def test_malformed_delays_are_refused(text, why):
    with pytest.raises(C.ConditionError, match=why):
        C.parse(text, now=0)


def test_a_delay_counts_from_when_its_condition_became_true():
    clock = C.Clock(record=True)
    assert ev('delay(ok(1), "60s")', {1: RUNNING}, 100, clock) is None and not clock.since
    assert ev('delay(ok(1), "60s")', {1: OK}, 200, clock) is None
    assert clock.changes == [("started", "delay(ok(1), 1m)", 200, 260)]
    assert ev('delay(ok(1), "60s")', {1: OK}, 259, clock) is None
    assert ev('delay(ok(1), "60s")', {1: OK}, 275, clock) is True and clock.elapsed == {"delay(ok(1), 1m)": 15}
    assert ev('delay(ok(1), "60s")', {1: FAILED}, 300, C.Clock(record=True)) is False


def test_and_waits_for_the_last_delay_or_takes_the_first():
    """Job 1 succeeds at t=0, job 2 at t=100. With && the 5m delay on job 2 decides (t=400);
    with || the 1m delay on job 1 does (t=60)."""
    for op, ready in (("&&", 400), ("||", 60)):
        text = f'delay(ok(1), "1m") {op} delay(ok(2), "5m")'
        clock = C.Clock(record=True)
        first = None
        for t in range(0, 600, 5):
            states = {1: OK, 2: OK if t >= 100 else RUNNING}
            if ev(text, states, t, clock):
                first = t
                break
        assert first == ready, (text, first)


def test_two_delays_on_the_same_job_keep_separate_clocks():
    """delay(ok(1), 1m) && !delay(ok(1), 10m): a window from 1 to 10 minutes after job 1 succeeds."""
    text = 'delay(ok(1), "1m") && !delay(ok(1), "10m")'
    clock = C.Clock(record=True)
    assert ev(text, {1: OK}, 0, clock) is None and len(clock.since) == 2
    assert ev(text, {1: OK}, 59, clock) is None
    assert ev(text, {1: OK}, 61, clock) is None  # the 10m delay has not elapsed: !None is None
    assert ev(text, {1: OK}, 601, clock) is False


def test_a_deadline_before_the_delay_ends_rules_the_job_out():
    text = 'delay(ok(1), "10m") && before("@300")'
    clock = C.Clock(record=True)
    assert ev(text, {1: OK}, 0, clock) is None
    assert ev(text, {1: OK}, 300, clock) is False


def test_after_and_delay_starts_at_the_earlier_or_the_later():
    earlier = 'after("@1000") || delay(ok(1), "1m")'
    later = 'after("@1000") && delay(ok(1), "1m")'
    for text, ok_at, ready in ((earlier, 0, 60), (earlier, 2000, 1000), (later, 0, 1000), (later, 980, 1040)):
        clock = C.Clock(record=True)
        st = {1: RUNNING}
        first = None
        for t in range(0, 3000, 10):
            if t >= ok_at:
                st = {1: OK}
            if ev(text, st, t, clock):
                first = t
                break
        assert first == ready, (text, ok_at, first)


def test_nested_delays_add_up():
    clock = C.Clock(record=True)
    text = 'delay(delay(ok(1), "1m"), "2m")'
    hits = [t for t in range(0, 400, 10) if ev(text, {1: OK}, t, clock)]
    assert hits[0] == 180


def test_the_clock_restarts_when_its_condition_stops_being_true():
    """A dependency that is rerun goes back to waiting: ok() is undecided again, the clock stops,
    and it starts again from the new success."""
    text = 'delay(ok(1), "1m")'
    clock = C.Clock(record=True)
    ev(text, {1: OK}, 0, clock)
    assert ev(text, {1: ("waiting", True)}, 30, clock) is None and not clock.since
    assert clock.changes[-1][:2] == ("reset", "delay(ok(1), 1m)")
    assert ev(text, {1: OK}, 100, clock) is None and ev(text, {1: OK}, 159, clock) is None
    assert ev(text, {1: OK}, 160, clock) is True


def test_clocks_from_events_start_again_after_a_rerun_request():
    events = [{"type": "delay_started", "key": "k", "at": 5.0}, {"type": "delay_reset", "key": "k"},
              {"type": "delay_started", "key": "k", "at": 9.0}]
    assert C.Clock.from_events(events).since == {"k": 9.0}
    assert C.Clock.from_events(events + [{"type": "rerun_requested"}]).since == {}


def test_explain_shows_the_countdown():
    clock = C.Clock({"delay(ok(1), 1m)": 100.0})
    text = C.explain(C.parse('delay(ok(1), "1m")'), lambda j: OK, now=130, clock=clock)
    assert text == 'delay(ok(1)✓, "1m") 30s left'
    fresh = C.explain(C.parse('delay(ok(1), "1m")'), lambda j: RUNNING, now=130)
    assert fresh == 'delay(ok(1)…, "1m") not started'


def test_python_api():
    c = nodus.after("2099-01-01 16:30") | nodus.delay(nodus.ok(12) & nodus.ok(13), "1m")
    assert str(c).endswith("|| delay(ok(12) && ok(13), 1m)")
    assert str(nodus.delay(nodus.ok(1), 90)) == "delay(ok(1), 1m30s)"
    with pytest.raises(ValueError):
        nodus.delay(nodus.ok(1), "soon")


# --------------------------------------------------------------------------- real jobs


def sub(store, cmd, tier, when=None, **kw):
    return submit_command(store, cmd, tier=tier, project="dl", when=[when] if when else [], **kw)


@pytest.mark.parametrize("tier", TIERS)
def test_a_job_starts_after_its_delay_without_a_sleeping_job(store, tier):
    a = sub(store, ["true"], tier)
    b = sub(store, ["true"], tier, when=f'delay(ok({a}), "3s")')
    assert store.spec(b)["schema"] == 3 == JOB_SCHEMA
    assert wait_for(lambda: store.refresh(a)["state"] == S.SUCCEEDED, 20)
    tick(store)
    started = [e for e in store.events(b) if e["type"] == "delay_started"]
    assert len(started) == 1 and store.refresh(b)["state"] == S.WAITING
    assert " left" in cli("show", str(b), home=store.home, check=True).stdout
    # nothing else touches the store: the tick scheduled for the deadline starts it
    assert wait_for(lambda: store.refresh(b)["state"] == S.SUCCEEDED, 30)
    assert store.refresh(b)["started"] >= started[0]["deadline"] - 1
    met = [e for e in store.events(b) if e["type"] == "condition_met"]
    assert len(met) == 1 and "delay(ok(" in met[0]["condition"]
    assert "started on" in cli("show", str(b), home=store.home, check=True).stdout


def test_a_restart_continues_the_countdown(store):
    a = sub(store, ["true"], "detached")
    b = sub(store, ["true"], "detached", when=f'delay(ok({a}), "1h")')
    assert wait_for(lambda: store.refresh(a)["state"] == S.SUCCEEDED, 20)
    tick(store)
    first = [e for e in store.events(b) if e["type"] == "delay_started"]
    again = Store(store.home)  # another process, after a restart
    time.sleep(1.1)
    tick(again)
    assert [e for e in again.events(b) if e["type"] == "delay_started"] == first
    again.close()
    api_cancel(store, b)


def api_cancel(store, jid):
    from nodus import api
    api.cancel([jid], store)


def test_a_time_fallback_wins_when_it_comes_first(store):
    a = sub(store, ["true"], "detached")
    b = sub(store, ["true"], "detached", when=f'after("@{time.time() + 2:.0f}") || delay(ok({a}), "30s")')
    assert wait_for(lambda: store.refresh(b)["state"] == S.SUCCEEDED, 30)
    met = [e for e in store.events(b) if e["type"] == "condition_met"][0]["condition"]
    assert met.startswith('after("') and "✓ ||" in met


def test_a_deadline_rules_out_a_delayed_job(store):
    a = sub(store, ["true"], "detached")
    b = sub(store, ["true"], "detached", when=f'delay(ok({a}), "1h") && before("@{time.time() + 2:.0f}")')
    assert wait_for(lambda: store.refresh(b)["state"] == S.SKIPPED, 30)
    assert not store.refresh(b).get("started") and not store.attempts(b)


def test_a_cancelled_dependency_never_starts_the_delayed_job(store):
    a = sub(store, ["sleep", "60"], "detached")
    b = sub(store, ["true"], "detached", when=f'delay(ok({a}), "1s")')
    api_cancel(store, a)
    assert wait_for(lambda: store.refresh(a)["state"] == S.CANCELLED, 20)
    tick(store)
    assert store.refresh(b)["state"] == S.DEPENDENCY_FAILED


def test_cli_refuses_a_malformed_delay(store):
    with pytest.raises((SubmitError, C.ConditionError), match="a condition and a duration"):
        sub(store, ["true"], "detached", when="delay(ok(1))")
    r = cli("submit", "--when", "delay(ok(1), soon)", "--", "true", home=store.home)
    assert r.returncode != 0 and "invalid duration" in r.stderr
