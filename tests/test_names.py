"""Job references by name: name, project::name, flow/task, project::flow/task."""

import json

import pytest

from nodus import api
from nodus import states as S
from nodus.jobspec import SubmitError, submit_flow
from nodus.store import StoreError

from .conftest import nodus


def sub(store, cmd, **kw):
    return api.submit(cmd, store=store, tier="detached", **kw)


def test_resolve_ref_forms(store):
    a1 = sub(store, ["true"], name="prep", project="p1")
    a2 = sub(store, ["true"], name="prep", project="p1")  # same name again: latest wins
    b = sub(store, ["true"], name="prep", project="p2")
    fid = submit_flow(store, json.dumps({"name": "sweep", "task": [
        {"name": "train", "cmd": ["true"], "matrix": {"lr": [1, 2]}}, {"name": "eval", "cmd": ["true"]}]}),
        project="p1", tier="detached")
    kids = store.children(fid)
    assert store.resolve_ref(str(a1), "p1") == [a1]
    assert store.resolve_ref("prep", "p1") == [a2]
    assert store.resolve_ref("p2::prep", "p1") == [b]
    assert store.resolve_ref("sweep/train", "p1") == kids[:2]
    assert store.resolve_ref("sweep/train[lr=2]", "p1") == [kids[1]]
    assert store.resolve_ref("p1::sweep/eval", "p2") == [kids[2]]
    assert store.resolve_ref(f"{fid}/eval", None) == [kids[2]]
    with pytest.raises(StoreError, match="there is one at p2::prep"):
        store.resolve_ref("prep", "p3")
    with pytest.raises(StoreError, match="no flow"):
        store.resolve_ref("nope/train", "p1")
    with pytest.raises(StoreError, match="no task"):
        store.resolve_ref("sweep/nope", "p1")
    api.wait([a1, a2, b, fid], store, timeout=30)


def test_conditions_by_name_across_projects(store):
    a = sub(store, ["true"], name="taskA", project="main")
    b = sub(store, ["false"], name="task2", project="project4")
    r = sub(store, ["true"], name="report", project="main", when="ok(taskA) && failed(project4::task2)")
    assert store.spec(r)["when"] == f"ok({a}) && failed({b})"  # bound to ids at submit time
    assert api.wait([r], store, timeout=30)[r]["state"] == S.SUCCEEDED
    c = sub(store, ["true"], project="main", after=["report"])
    assert api.wait([c], store, timeout=30)[c]["state"] == S.SUCCEEDED


def test_flow_tasks_can_depend_on_outside_jobs(store):
    ext = sub(store, ["false"], name="external", project="x")
    fid = submit_flow(store, json.dumps({"task": [
        {"name": "a", "cmd": ["true"], "after": ["external"]},
        {"name": "b", "cmd": ["true"], "after_fail": ["external"]}]}), project="x", tier="detached")
    api.wait([fid], store, timeout=30)
    states = {store.spec(k)["key"]: store.refresh(k)["state"] for k in store.children(fid)}
    assert states == {"a": S.DEPENDENCY_FAILED, "b": S.SUCCEEDED}
    assert store.refresh(ext)["state"] == S.FAILED


def test_flow_sibling_names_win_over_store(store):
    sub(store, ["false"], name="prep", project="x")  # an outside job with the same name
    fid = submit_flow(store, json.dumps({"task": [
        {"name": "prep", "cmd": ["true"]}, {"name": "next", "cmd": ["true"], "after": ["prep"]}]}),
        project="x", tier="detached")
    assert api.wait([fid], store, timeout=30)[fid]["state"] == S.SUCCEEDED


@pytest.mark.parametrize("bad", ["123", "a/b", "p::q", "has space", ""])
def test_invalid_names(store, bad):
    with pytest.raises(SubmitError):
        sub(store, ["true"], name=bad)


def test_flow_name_validated(store):
    with pytest.raises(SubmitError, match="flow name"):
        submit_flow(store, '[[task]]\nname="a"\ncmd="x"', name="42")


def test_cli_commands_accept_names(home, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    nodus("submit", "-n", "hello", "--", "sh", "-c", "echo hi", home=home, check=True)
    assert nodus("wait", "-q", "hello", home=home).returncode == 0
    assert nodus("logs", "hello", home=home, check=True).stdout == "hi\n"
    assert "hello" in nodus("show", "hello", home=home, check=True).stdout
    r = nodus("submit", "-n", "later", "--after", "hello", "--", "true", home=home, check=True)
    assert nodus("wait", "-q", r.stdout.strip(), home=home).returncode == 0
    show = nodus("show", "later", home=home, check=True).stdout
    assert "ok(hello#1)✓" in show
    nodus("submit", "-p", "other", "-n", "far", "--", "sleep", "30", home=home, check=True)
    assert "far" not in nodus("cancel", "other::far", home=home, check=True).stderr
    assert nodus("wait", "-q", "other::far", home=home).returncode == 120
    r = nodus("show", "nope", home=home)
    assert r.returncode == 2 and "no job named 'nope'" in r.stderr
