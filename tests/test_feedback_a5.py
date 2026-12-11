"""Fixes from user feedback after 0.2.0a4: references, durations, estimates, submit checks,
progress in JSON, named checks, extra logs, the sampling interval."""

import json
import os
import shlex
import sys

from .conftest import nodus, wait_for


def test_names_are_found_with_p_s_or_when_unique(home):
    r = nodus("submit", "-p", "alpha", "-s", "val/b", "-n", "X", "--tier", "detached", "--json", "--", "true",
              home=home, check=True)
    out = json.loads(r.stdout)
    assert out["ref"] == "@alpha/val/b/X"
    jid = out["id"]
    nodus("wait", "--timeout", "1m", "@alpha/val/b/X", home=home, check=True)
    # -p and -s say where to look
    r = nodus("show", "-p", "alpha", "-s", "val/b", "X", "--json", home=home, check=True)
    assert json.loads(r.stdout)["status"]["id"] == jid
    r = nodus("logs", "-p", "alpha", "val/b/X", home=home, check=True)
    # read-only commands find a name that is unique in the store, and say so
    r = nodus("wait", "X", home=home)
    assert r.returncode == 0 and "@alpha/val/b/X" in r.stderr
    # commands that change a job never guess
    r = nodus("archive", "X", home=home)
    assert r.returncode != 0 and "there is one at @alpha/val/b/X" in r.stderr
    # two places: refused, naming both
    nodus("submit", "-p", "beta", "-n", "X", "--tier", "detached", "--", "true", home=home, check=True)
    r = nodus("show", "X", home=home)
    assert r.returncode != 0 and "@alpha/val/b/X" in r.stderr and "@beta/X" in r.stderr


def test_durations_in_wait_and_grace(home):
    r = nodus("submit", "-n", "d", "--grace", "2m", "--tier", "detached", "--json", "--", "true", home=home,
              check=True)
    jid = json.loads(r.stdout)["id"]
    assert nodus("wait", "--timeout", "120m", str(jid), home=home).returncode == 0
    assert nodus("wait", "--timeout", "90", str(jid), home=home).returncode == 0
    r = nodus("wait", "--timeout", "soon", str(jid), home=home)
    assert r.returncode == 2 and "invalid duration" in r.stderr


def test_grace_is_stored_in_seconds(store):
    from nodus.cli import _duration
    assert _duration("2m") == 120 and _duration("90") == 90


def test_preflight_warns_about_what_would_fail_at_start(tmp_path):
    from nodus.jobspec import preflight
    (tmp_path / "run.py").write_text("print(1)\n")
    assert preflight(["python3", "run.py"], cwd=str(tmp_path)) == []
    assert preflight("python3 run.py > out.txt", cwd=str(tmp_path)) == []  # redirection: not checked
    assert preflight(["true"], cwd=str(tmp_path)) == []
    assert "does not exist" in preflight(["python3", "missing.py"], cwd=str(tmp_path))[0]
    assert preflight(["python3", "-c", "print(1)"], cwd=str(tmp_path)) == []
    assert "not found on the job's PATH" in preflight(["no-such-tool-xyz"], cwd=str(tmp_path))[0]
    assert "not found" in preflight("no-such-tool-xyz --flag", cwd=str(tmp_path))[0]
    assert "working directory" in preflight(["true"], cwd=str(tmp_path / "later"))[0]
    assert "does not exist" in preflight(["./build.sh"], cwd=str(tmp_path))[0]


def test_submit_warns_and_strict_refuses(home, tmp_path):
    r = nodus("submit", "-n", "typo", "--tier", "detached", "--cwd", str(tmp_path), "--", "no-such-tool-xyz",
              home=home)
    assert r.returncode == 0 and "warning: the program no-such-tool-xyz" in r.stderr
    r = nodus("submit", "-n", "typo2", "--strict", "--tier", "detached", "--", "no-such-tool-xyz", home=home)
    assert r.returncode != 0 and "not submitted" in r.stderr
    assert "typo2" not in nodus("ls", "--all", home=home).stdout


def test_progress_and_checks_in_json_and_text(home):
    n = f"{shlex.quote(sys.executable)} -m nodus.cli progress"
    script = (f'{n} --steps build cases; {n} 3/4 --step build -m "synth"; {n} 15/16 --step cases -m "case 15"; '
              f'{n} --check case1 --result pass; {n} --check case2 --result FAIL -m "timing"; '
              f'{n} --check case3 --result flaky; exit 3')
    r = nodus("submit", "-n", "drv", "--tier", "detached", "--shell", "--json", "--", script, home=home, check=True)
    jid = json.loads(r.stdout)["id"]
    assert nodus("wait", str(jid), home=home).returncode == 3
    show = json.loads(nodus("show", str(jid), "--json", home=home, check=True).stdout)
    pg = show["progress"]
    assert pg["phase"] == "cases" and pg["done"] == 15 and pg["total"] == 16 and pg["message"] == "case 15"
    assert pg["updated_at"] and pg["eta_s"] is None  # ended: no estimate
    assert [m["name"] for m in pg["milestones"]] == ["build", "cases"]
    assert [(c["name"], c["result"]) for c in pg["checks"]] == [("case1", "passed"), ("case2", "failed"),
                                                                ("case3", "flaky")]
    assert pg["checks"][1]["message"] == "timing"
    row = next(x for x in json.loads(nodus("ls", "--json", home=home, check=True).stdout) if x["id"] == jid)
    assert row["progress"]["done"] == 15 and len(row["progress"]["checks"]) == 3
    text = nodus("show", str(jid), home=home, check=True).stdout
    assert "checks     1 passed, 1 failed, 1 flaky" in text and "✗ case2" in text and "timing" in text
    # a job without progress has none
    r = nodus("submit", "-n", "plain", "--tier", "detached", "--json", "--", "true", home=home, check=True)
    pid = json.loads(r.stdout)["id"]
    nodus("wait", str(pid), home=home, check=True)
    assert json.loads(nodus("show", str(pid), "--json", home=home, check=True).stdout)["progress"] is None


def test_check_arguments_and_python_api(tmp_path, monkeypatch):
    import nodus as pkg
    from nodus import milestones as MS
    path = tmp_path / "progress.jsonl"
    monkeypatch.setenv(MS.ENV, str(path))
    assert pkg.check("a", True) and pkg.check("b", "skip") and pkg.check("a", False, "retried")
    st = MS.Reader().read(str(path))
    assert [(c["name"], c["result"], c["message"]) for c in st["checks"]] == [("b", "skipped", None),
                                                                            ("a", "failed", "retried")]
    try:
        pkg.check("c", None)
    except ValueError:
        pass
    else:
        raise AssertionError("a check without a result was accepted")
    monkeypatch.setenv("NODUS_PROGRESS", str(path))
    r = nodus("progress", "--check", "x")
    assert r.returncode == 2 and "go together" in r.stderr


def test_estimates_wait_for_enough_progress():
    from nodus import milestones as MS
    assert MS.eta(None, 0.01, 1, 601) is None  # 1 % done: too little to draw a line through
    assert MS.eta(None, 0.5, 1, 31) is None  # half a minute in: too early
    assert MS.eta(None, 0.5, 1, 601) == 600


def test_also_log_files_are_recorded_listed_and_read(home, tmp_path):
    script = "echo starting; mkdir -p out; echo 'tool line 1' > out/tool.log; echo 'tool line 2' >> out/tool.log"
    r = nodus("submit", "-n", "viv", "--tier", "detached", "--cwd", str(tmp_path), "--also-log", "out/tool.log",
              "--shell", "--json", "--", script, home=home, check=True)
    jid = json.loads(r.stdout)["id"]
    nodus("wait", str(jid), home=home, check=True)
    spec = json.loads(nodus("show", str(jid), "--json", home=home, check=True).stdout)["spec"]
    assert spec["also_logs"] == [str(tmp_path / "out" / "tool.log")]
    r = nodus("logs", str(jid), home=home, check=True)
    assert r.stdout == "starting\n" and "--file 1:" in r.stderr
    assert nodus("logs", str(jid), "--file", "1", home=home, check=True).stdout == "tool line 1\ntool line 2\n"
    assert nodus("logs", str(jid), "--file", "tool.log", "-n", "1", home=home, check=True).stdout == "tool line 2\n"
    both = nodus("logs", str(jid), "--all", home=home, check=True).stdout
    assert "==> output:" in both and "==> --file 1:" in both and both.index("starting") < both.index("tool line 1")
    r = nodus("logs", str(jid), "--file", "2", home=home)
    assert r.returncode == 2 and "1: " in r.stderr
    assert "also logs  --file 1:" in nodus("show", str(jid), home=home, check=True).stdout
    # a job without other logs has no such key at all (records written by older versions look alike)
    r = nodus("submit", "-n", "plain2", "--tier", "detached", "--json", "--", "true", home=home, check=True)
    plain = json.loads(nodus("show", str(json.loads(r.stdout)["id"]), "--json", home=home, check=True).stdout)
    assert "also_logs" not in plain["spec"]


def test_also_log_in_flows(store, tmp_path):
    from nodus.jobspec import submit_flow
    fid = submit_flow(store, {"name": "f", "task": [{"name": "a", "cmd": ["true"], "also_log": "a.log"}]},
                      cwd=str(tmp_path), tier="detached")
    (kid,) = store.children(fid)
    assert store.spec(kid)["also_logs"] == [str(tmp_path / "a.log")]


def test_adopt_sample_every(store, spawn, gate):
    import pytest
    from nodus.adoption import AdoptError, adopt
    from nodus.util import read_json

    pid, _ = spawn(gate.cmd("t"))
    gate.ready("t")
    with pytest.raises(AdoptError, match="between"):
        adopt(store, pid, project="ad", name="slow", sample_every=0.1)
    jid = adopt(store, pid, project="ad", name="slow", sample_every=30.0)
    adir = store.attempt_dir(jid, store.attempts(jid)[-1])
    assert read_json(os.path.join(adir, "launch.json"))["adopt"]["sample_every"] == 30.0
    assert store.spec(jid)["observe"]["sample_every"] == 30.0  # later attempts keep it
    assert wait_for(lambda: (read_json(os.path.join(adir, "usage.json")) or {}).get("interval_s") == 30.0)
    gate.release("t")
