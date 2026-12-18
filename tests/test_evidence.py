"""Evidence and cancellation in launch conditions: cancelled(J), check(J, NAME) on a job's named
checks, exists(PATH) on completion markers, and `cancel --dependents`."""

import json
import os
import sys
import time

import pytest

from nodus import conditions as C
from nodus import states as S
from nodus.jobspec import submit_command
from nodus.scheduler import tick

from .conftest import TIERS, nodus as cli, wait_for


def sub(store, cmd, when=None, tier="detached", **kw):
    return submit_command(store, cmd, tier=tier, project="ev", when=[when] if when else [], **kw)


def progress_cmd(*args):
    """A job that records a named check through the CLI, as a script would."""
    return [sys.executable, "-m", "nodus.cli", "progress", *args]


def look(states, checks=None):
    f = lambda j: states[j]  # noqa: E731
    f.check = lambda j, n: (checks or {}).get((j, n))
    return f


# --------------------------------------------------------------------------- the language


def test_cancelled_is_true_only_for_a_cancelled_job():
    node = C.parse("cancelled(1)")
    assert C.evaluate(node, look({1: ("running", True)})) is None
    assert C.evaluate(node, look({1: (S.CANCELLED, True)})) is True
    assert C.evaluate(node, look({1: (S.FAILED, True)})) is False
    assert C.evaluate(node, look({1: (S.SUCCEEDED, True)})) is False


@pytest.mark.parametrize("state,result,value", [
    ("running", None, None),          # not recorded yet: wait
    ("running", "passed", True),      # certified while still running
    ("running", "failed", False),
    ("running", "skipped", False),
    (S.SUCCEEDED, None, False),       # ended without certifying: never will
    (S.SUCCEEDED, "passed", True),
])
def test_check_needs_the_named_check_to_pass(state, result, value):
    lk = look({1: (state, True)}, {(1, "verified"): result} if result else {})
    assert C.evaluate(C.parse('check(1, "verified")'), lk) is value


def test_exists_is_never_false(tmp_path):
    marker = tmp_path / "VERIFIED"
    node = C.parse(f'exists("{marker}")')
    assert C.evaluate(node, look({})) is None
    assert C.evaluate(C.parse(f'!exists("{marker}")'), look({})) is None
    marker.write_text("")
    assert C.evaluate(node, look({})) is True
    (tmp_path / "dir").mkdir()
    assert C.evaluate(C.parse(f'exists("{tmp_path / "dir"}")'), look({})) is None  # a regular file only


def test_explain_can_hide_paths(tmp_path):
    text = C.explain(C.parse(f'exists("{tmp_path}/x/VERIFIED")'), look({}), paths=False)
    assert str(tmp_path) not in text and text == 'exists("…")…'


@pytest.mark.parametrize("text,why", [
    ('exists("relative/VERIFIED")', "absolute path"),
    ("check(1)", "a job and a check name"),
    ("check(1, )", "expected"),
])
def test_malformed_evidence_terms_are_refused(text, why):
    with pytest.raises(C.ConditionError, match=why):
        C.parse(text)


# --------------------------------------------------------------------------- real jobs


def test_cancelled_runs_a_cleanup_and_nothing_else(store):
    a = sub(store, ["sleep", "60"])
    clean = sub(store, ["true"], when=f"cancelled({a})")
    nxt = sub(store, ["true"], when=f"ok({a})")
    from nodus import api
    api.cancel([a], store)
    assert wait_for(lambda: store.refresh(a)["state"] == S.CANCELLED, 20)
    tick(store)
    assert wait_for(lambda: store.refresh(clean)["state"] == S.SUCCEEDED, 20)
    assert store.refresh(nxt)["state"] == S.DEPENDENCY_FAILED
    assert store.spec(clean)["schema"] == 3


def test_cancel_dependents_cancels_the_waiting_chain_only(store):
    a = sub(store, ["sleep", "60"])
    b = sub(store, ["true"], when=f"ok({a})")
    c = sub(store, ["true"], when=f"done({b})")
    other = sub(store, ["sleep", "60"])
    r = cli("cancel", "--dependents", str(a), home=store.home, check=True)
    assert all(f"job {j}:" in r.stdout for j in (a, b, c)) and f"job {other}:" not in r.stdout
    assert wait_for(lambda: all(store.refresh(j)["state"] == S.CANCELLED for j in (a, b, c)), 20)
    assert store.refresh(other)["state"] == S.RUNNING
    from nodus import api
    api.cancel([other], store)


@pytest.mark.parametrize("tier", TIERS)
def test_a_job_waits_for_another_jobs_named_check(store, tier):
    a = sub(store, progress_cmd("--check", "verified", "--result", "pass"), tier=tier)
    b = sub(store, ["true"], when=f'check({a}, "verified")', tier=tier)
    bad = sub(store, progress_cmd("--check", "verified", "--result", "fail"), tier=tier)
    c = sub(store, ["true"], when=f'check({bad}, "verified")', tier=tier)
    silent = sub(store, ["true"], tier=tier)
    d = sub(store, ["true"], when=f'check({silent}, "verified")', tier=tier)
    assert wait_for(lambda: store.refresh(b)["state"] == S.SUCCEEDED, 30)
    assert wait_for(lambda: store.refresh(c)["state"] == S.DEPENDENCY_FAILED, 30)
    assert wait_for(lambda: store.refresh(d)["state"] == S.DEPENDENCY_FAILED, 30)
    assert 'check(' in cli("show", str(b), home=store.home, check=True).stdout


def test_a_job_starts_when_both_markers_exist_or_at_the_cutoff(store, tmp_path):
    """The scientific example: evaluate one minute (here 2 s) after both runs certify, or at a
    fixed cutoff, whichever comes first. Markers are published atomically."""
    a, b = tmp_path / "run-A" / "VERIFIED", tmp_path / "run-B" / "VERIFIED"
    a.parent.mkdir()
    b.parent.mkdir()
    cond = f'after("2099-01-01") || delay(exists("{a}") && exists("{b}"), "2s")'
    ev = sub(store, ["true"], when=cond)
    tick(store)
    timers = json.load(open(os.path.join(store.home, "timers.json")))["at"]
    assert any(time.time() < t <= time.time() + C.EXISTS_EVERY + 1 for t in timers)  # it will look again
    for m in (a, b):
        tmp = m.parent / ".VERIFIED.tmp"
        tmp.write_text("")
        os.rename(tmp, m)
    tick(store)  # what the minute's tick would do
    assert store.refresh(ev)["state"] == S.WAITING
    assert wait_for(lambda: store.refresh(ev)["state"] == S.SUCCEEDED, 30)
    met = [e for e in store.events(ev) if e["type"] == "condition_met"][0]["condition"]
    assert met.count("✓") >= 2


def test_progress_only_view_hides_marker_paths(store, tmp_path):
    marker = tmp_path / "secret-run" / "VERIFIED"
    j = sub(store, ["true"], when=f'exists("{marker}")')
    shown = cli("--progress-only", "show", str(j), home=store.home, check=True).stdout
    assert "secret-run" not in shown and 'exists("…")' in shown
    assert "secret-run" in cli("show", str(j), home=store.home, check=True).stdout
    from nodus import api
    api.cancel([j], store)
