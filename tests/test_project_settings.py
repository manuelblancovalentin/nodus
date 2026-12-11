"""Per-project observe settings (projects.json): blind or no-log by default for adopt, as a floor."""

import json

import pytest

import nodus
from nodus import projects as P
from nodus.adoption import AdoptError, adopt

from .conftest import nodus as cli


def test_setting_is_a_floor_for_adopt(store, spawn, gate, monkeypatch):
    P.set_observe(store, "trial", "blind", note="campaign starts")
    pid, log = spawn(gate.cmd("t") + "; echo SECRET-RESULT")
    gate.ready("t")
    plan = adopt(store, pid, project="trial", name="run", dry_run=True)
    a = plan["attempt"]
    assert a["blind"] and a["no_log"] and a["argv"] == [] and a["cwd"] is None and a["log"] is None
    assert plan["setting"].startswith("blind (project trial's setting")
    with pytest.raises(AdoptError, match="never records a log"):
        adopt(store, pid, project="trial", log=log)
    P.set_observe(store, "defaultproj", "no-log")
    monkeypatch.setenv("NODUS_PROJECT", "defaultproj")  # the project a process's directory gives
    with pytest.raises(AdoptError, match="pass -p defaultproj"):  # never inferred
        adopt(store, pid, name="x")
    jid = adopt(store, pid, project="trial", name="run")
    assert store.spec(jid)["observe"]["blind"] and store.spec(jid)["argv"] == []
    gate.release("t")


def test_no_log_floor_and_stricter_flags(store, spawn, gate):
    P.set_observe(store, "quiet", "no-log")
    pid, _ = spawn(gate.cmd("t"))
    gate.ready("t")
    plan = adopt(store, pid, project="quiet", dry_run=True)
    assert plan["attempt"]["no_log"] and not plan["attempt"]["blind"] and plan["attempt"]["argv"]
    assert adopt(store, pid, project="quiet", blind=True, dry_run=True)["attempt"]["blind"]  # stricter: fine
    from nodus.adoption import check_progress
    with pytest.raises(AdoptError, match="--no-log"):
        adopt(store, pid, project="quiet", progress=check_progress("tqdm"), dry_run=True)
    # weakening is a change of the setting, kept in its history
    P.set_observe(store, "quiet", "normal")
    assert not adopt(store, pid, project="quiet", dry_run=True)["attempt"]["no_log"]
    assert [h["observe"] for h in P.settings(store)["quiet"]["history"]] == ["no-log", "normal"]
    gate.release("t")


def test_cli_and_python(home):
    r = cli("project", "set", "trial", "--observe", "blind", "--note", "unblinding in March", home=home, check=True)
    assert "blind by default" in r.stdout and "0.2.0a4 and earlier ignore" in r.stderr
    assert json.loads(cli("project", "show", "trial", "--json", home=home, check=True).stdout)["observe"] == "blind"
    assert "trial" in cli("project", "ls", home=home, check=True).stdout
    shown = cli("project", "show", "trial", home=home, check=True).stdout
    assert "set to blind: unblinding in March" in shown
    assert cli("project", "set", "trial", "--observe", "loud", home=home).returncode == 2
    with nodus.JobManager(home=home):
        nodus.set_project("other", observe="no-log")
        assert nodus.project_settings()["other"]["observe"] == "no-log"
    with pytest.raises(ValueError):
        P.set_observe(nodus.Store(home), "x", "loud")


def test_unknown_level_is_the_strictest(store):
    import os
    from nodus.util import write_json_atomic
    write_json_atomic(os.path.join(store.home, P.FILE), {"projects": {"p": {"observe": "sealed"}}})
    assert P.observe_floor(store, "p") == "blind" and P.observe_floor(store, "q") == "normal"


def test_a_job_adopted_before_the_project_became_blind(store, spawn, gate):
    pid, _ = spawn(gate.cmd("a"))
    gate.ready("a")
    jid = adopt(store, pid, project="late", name="run")
    gate.release("a")
    from .conftest import wait_for
    assert wait_for(lambda: store.refresh(jid)["state"] not in ("running", "starting"), timeout=30)
    P.set_observe(store, "late", "blind")
    pid2, _ = spawn(gate.cmd("b"))
    gate.ready("b")
    with pytest.raises(AdoptError, match="was not adopted blind"):
        adopt(store, pid2, job=jid)
    gate.release("b")
