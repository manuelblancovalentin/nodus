"""Job references are paths: name, scope/name, flow/task, flow/task:0, @project/..., and the old
project::name form."""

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
    assert store.resolve_ref("@p2/prep", "p1") == [b]
    assert store.resolve_ref("sweep/train", "p1") == kids[:2]
    assert store.resolve_ref("sweep/train[lr=2]", "p1") == [kids[1]]
    assert store.resolve_ref("@p1/sweep/eval", "p2") == [kids[2]]
    assert store.resolve_ref(f"{fid}/eval", None) == [kids[2]]
    with pytest.raises(StoreError, match="there is one at @p2/prep"):
        store.resolve_ref("prep", "p3")
    with pytest.raises(StoreError, match="no job named 'nope/train' in project 'p1'"):
        store.resolve_ref("nope/train", "p1")
    with pytest.raises(StoreError, match="no task"):
        store.resolve_ref("sweep/nope", "p1")
    api.wait([a1, a2, b, fid], store, timeout=30)


def test_paths_scopes_runs_and_the_old_form(store):
    top = sub(store, ["true"], name="data", project="p")
    inner = sub(store, ["true"], name="data", project="p", scope="exp/a")
    mid = sub(store, ["true"], name="data", project="p", scope="exp::b")  # old separator, normalised
    assert store.spec(mid)["scope"] == "exp/b"
    fid = submit_flow(store, json.dumps({"name": "sweep", "task": [
        {"name": "train", "cmd": ["true"], "matrix": {"lr": [1, 2], "bs": [8, 16]}},
        {"name": "eval", "cmd": ["true"], "after": ["train:lr=2,bs=16"]},
        {"name": "first", "cmd": ["true"], "after": ["train:0"]}]}), project="p", scope="exp/a", tier="detached")
    kids = store.children(fid)
    r = lambda ref, scope="": store.resolve_ref(ref, "p", scope)  # noqa: E731
    assert r("data") == [top] and r("data", "exp/a") == [inner]  # current scope first
    assert r("data", "exp/a/deeper") == [inner]                    # then outwards
    assert r("exp/a/data") == r("@p/exp/a/data") == [inner]        # relative and absolute paths
    assert r("a/data", "exp") == [inner] and r("b/data", "exp") == [mid]
    assert store.resolve_ref("p::exp::a::data", "other") == [inner]  # 0.2.0a0 form still read
    assert r("exp/a/sweep/train") == kids[:4]                       # a matrix task: all its runs
    assert r("exp/a/sweep/train:1") == [kids[1]]                    # one run, by position
    assert r("sweep/train:bs=16", "exp/a") == [kids[1], kids[3]]    # by matrix values
    assert r("sweep/train:lr=2,bs=16", "exp/a") == [kids[3]]
    assert store.ref_of(kids[3]) == "@p/exp/a/sweep/train[lr=2,bs=16]"
    assert r(store.ref_of(kids[3])) == [kids[3]] and store.ref_of(inner) == "@p/exp/a/data"
    when = {store.spec(k)["key"]: store.spec(k).get("when") for k in kids}
    assert when["eval"] == f"ok({kids[3]})" and when["first"] == f"ok({kids[0]})"
    for bad, msg in (("sweep/train:9", "no run"), ("data:0", "no run"), ("@p", "malformed"),
                     ("a//b", "malformed"), ("x:", "nothing after")):
        with pytest.raises(StoreError, match=msg):
            r(bad, "exp/a")
    with pytest.raises(SubmitError, match="no run 'train:7'"):
        submit_flow(store, json.dumps({"task": [{"name": "train", "cmd": ["true"], "matrix": {"x": [1]}},
                                                {"name": "e", "cmd": ["true"], "after": ["train:7"]}]}),
                    project="p", tier="detached")
    api.wait([top, inner, mid, fid], store, timeout=30)


def test_ambiguous_path_is_refused(store):
    j = sub(store, ["true"], name="eval", project="p", scope="sweep")
    fid = submit_flow(store, json.dumps({"name": "sweep", "task": [{"name": "eval", "cmd": ["true"]}]}),
                      project="p", tier="detached")
    with pytest.raises(StoreError, match="ambiguous"):
        store.resolve_ref("sweep/eval", "p")
    api.wait([j, fid], store, timeout=30)


def test_project_names(store):
    assert store.spec(sub(store, ["true"], project="@vis", name="x"))["project"] == "vis"
    for bad in ("a/b", "a:b", "12"):
        with pytest.raises(SubmitError, match="invalid project"):
            sub(store, ["true"], project=bad)


def test_conditions_by_name_across_projects(store):
    a = sub(store, ["true"], name="taskA", project="main")
    b = sub(store, ["false"], name="task2", project="project4")
    r = sub(store, ["true"], name="report", project="main", when="ok(taskA) && failed(@project4/task2)")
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


@pytest.mark.parametrize("bad", ["123", "a/b", "p::q", "p:q", "@p", "has space", ""])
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
    assert "far" not in nodus("cancel", "@other/far", home=home, check=True).stderr
    assert nodus("wait", "-q", "@other/far", home=home).returncode == 120
    r = nodus("show", "nope", home=home)
    assert r.returncode == 2 and "no job named 'nope'" in r.stderr
