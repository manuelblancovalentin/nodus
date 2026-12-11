"""What each confidentiality mode keeps out of the store and out of every view (docs/confidentiality.md).

Synthetic markers stand for result-bearing text in every channel a process or a job can put it:
its arguments, its directory's name, a git branch, its output and the output file's name, its
progress step names and messages, and an environment variable. Every route a person or a program
can see is searched for them: the store's bytes, CLI text and JSON, notifications, the blinded view
and the panel. The controls show that each search does find the marker when the mode is off.
"""

import asyncio
import json
import os
import subprocess

import pytest

from nodus import api
from nodus import states as S
from nodus.adoption import AdoptError, adopt, check_completion, check_progress
from nodus.store import Store

from .conftest import nodus as run_cli, wait_for
from .test_no_log import _store_bytes

M_ARGV, M_CWD, M_BRANCH = "MARK-ARGV-ARM-B", "MARK-CWD-COHORT2", "mark-branch-responders"
M_OUT, M_LOGNAME, M_STEP, M_MSG = "MARK-OUT-PVALUE", "MARK-LOGNAME", "MARK-STEP-UNBLIND", "MARK-MSG-EFFECT"
M_ENV = "MARK-ENV-SECRET"
ALL = [M_ARGV, M_CWD, M_BRANCH, M_OUT, M_LOGNAME, M_STEP, M_MSG, M_ENV]


@pytest.fixture
def work(tmp_path):
    """A working directory with a sensitive name, in a git repository on a sensitive branch."""
    d = tmp_path / M_CWD
    d.mkdir()
    if subprocess.run(["git", "--version"], capture_output=True).returncode == 0:
        subprocess.run(["git", "init", "-q", "-b", M_BRANCH, str(d)], check=True)
        subprocess.run(["git", "-C", str(d), "-c", "user.name=t", "-c", "user.email=t@example.invalid",
                        "commit", "-q", "--allow-empty", "-m", "x"], check=True)
    return d


def _experiment(work, gate, name="x"):
    """A script whose arguments, directory, output and progress all carry markers. Its progress and
    completion files are outside the sensitive directory: nodus records the paths it is given."""
    (work / f"{name}.sh").write_text(
        f"echo '{M_OUT}'\n"
        f"echo '{{\"done\": 3, \"total\": 10, \"step\": \"{M_STEP}\", \"msg\": \"{M_MSG}\"}}' > ../progress.json\n"
        f"{gate.cmd(name)}\n"
        "echo '{\"status\": \"completed\"}' > ../done.json\n")
    return f"cd {work} && {M_ENV.replace('-', '_')}=1 exec sh {name}.sh {M_ARGV}"


def _views(home, jid, env=None):
    cmds = [("show", str(jid)), ("show", "--json", str(jid)), ("ls", "-a"), ("ls", "-a", "--json"),
            ("observations", "--json"), ("notify", "ls", "--all", "--json"), ("blinded", "--json"),
            ("wait", "--json", "--timeout", "2", str(jid)), ("tree", str(jid)), ("stats",), ("stats", "--json"),
            ("slots",), ("resource",), ("doctor",)]
    out = []
    for c in cmds:
        r = subprocess.run([__import__("sys").executable, "-m", "nodus.cli", *c], capture_output=True, text=True,
                           env=dict(os.environ, NODUS_HOME=home, **(env or {})), timeout=60)
        out.append(r.stdout + r.stderr)
    return "\n".join(out)


def _panel_text(home, jid, env):
    from nodus.tui import NodusApp

    old = {k: os.environ.get(k) for k in env}
    os.environ.update(env)
    try:
        text = {}

        async def main():
            app = NodusApp(Store(home), interval=0.3)
            async with app.run_test(size=(200, 50)) as pilot:
                await pilot.pause(0.6)
                app.selected = f"j:{jid}"
                app.refresh_view()
                await pilot.pause(0.4)
                t = app.query_one("#jobs")
                rows = [" ".join(str(c) for c in t.get_row_at(i)) for i in range(t.row_count)]
                text["v"] = "\n".join(rows) + str(app.query_one("#details").render())
        asyncio.run(main())
        return text["v"]
    finally:
        for k, v in old.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v


def test_blind_observation_keeps_every_marker_out_of_the_store(store, spawn, gate, work):
    run_cli("notify", "on", home=store.home, check=True)
    pid, _ = spawn(_experiment(work, gate), log=M_LOGNAME + ".log")
    gate.ready("x")
    prog = check_progress(file=str(work.parent / "progress.json"), mapping="done=done,total=total,step=step,message=msg")
    with pytest.raises(AdoptError, match="explicit project"):
        adopt(store, pid, blind=True, progress=prog)
    jid = adopt(store, pid, project="trial", name="run7", tags=["wave2"], blind=True, progress=prog,
                completion=check_completion(str(work.parent / "done.json"), None))
    wait_for(lambda: os.path.exists(os.path.join(store.attempt_dir(jid, 1), "progress.jsonl")))
    gate.release("x")
    st = api.wait([jid], store, timeout=60)[jid]
    blob = _store_bytes(store.home)
    for m in ALL:
        assert m.encode() not in blob, m
    seen = _views(store.home, jid) + _panel_text(store.home, jid, {})
    for m in ALL:
        assert m not in seen, m
    # what blind observation keeps: the names and tags given, numbers, the outcome
    show = run_cli("show", str(jid), home=store.home).stdout
    assert "run7" in show and "wave2" in show and "not recorded: adopted with --blind" in show
    assert st["state"] == S.SUCCEEDED
    prog_lines = open(os.path.join(store.attempt_dir(jid, 1), "progress.jsonl")).read()
    assert '"done": 3' in prog_lines and "step" not in prog_lines and "message" not in prog_lines


def test_blind_is_kept_for_later_attempts_and_cannot_be_added_late(store, spawn, gate, work):
    pid, _ = spawn(_experiment(work, gate))
    gate.ready("x")
    plain = adopt(store, pid, project="trial", name="open", external_id="e1")
    gate.release("x")
    api.wait([plain], store, timeout=60)
    p2, _ = spawn(_experiment(work, gate, "y"))
    with pytest.raises(AdoptError, match="not adopted with --blind"):
        adopt(store, p2, project="trial", external_id="e1", blind=True)
    gate.release("y")


def test_progress_only_hides_results_from_every_view_but_not_from_the_store(store, spawn, gate, work):
    run_cli("notify", "on", home=store.home, check=True)
    pid, _ = spawn(_experiment(work, gate), log=M_LOGNAME + ".log")
    gate.ready("x")
    jid = adopt(store, pid, project="trial", name="run8",
                progress=check_progress(file=str(work.parent / "progress.json"), mapping="done=done,total=total,message=msg"),
                completion=check_completion(str(work.parent / "done.json"), None))
    wait_for(lambda: os.path.exists(os.path.join(store.attempt_dir(jid, 1), "progress.jsonl")))
    shown = [M_ARGV, M_CWD, M_LOGNAME, M_MSG]
    plain = _views(store.home, jid) + _panel_text(store.home, jid, {})
    assert all(m in plain for m in (M_ARGV, M_CWD)), "control: the views do show them normally"
    hidden = _views(store.home, jid, {"NODUS_PROGRESS_ONLY": "1"}) + _panel_text(store.home, jid,
                                                                                  {"NODUS_PROGRESS_ONLY": "1"})
    for m in shown + [M_BRANCH, M_OUT]:
        assert m not in hidden, m
    assert "(hidden: progress-only)" in hidden and "run8" in hidden  # names stay
    assert M_ARGV.encode() in _store_bytes(store.home)  # a display mode: the store still has it
    gate.release("x")


def test_the_markers_are_findable_without_any_mode(store, spawn, gate, work):
    """Control for the store search: the same markers in a plain observation are found."""
    pid, _ = spawn(_experiment(work, gate), log=M_LOGNAME + ".log")
    gate.ready("x")
    adopt(store, pid, project="trial", name="ctl")
    blob = _store_bytes(store.home)
    for m in (M_ARGV, M_CWD, M_LOGNAME):
        assert m.encode() in blob, m
    if subprocess.run(["git", "--version"], capture_output=True).returncode == 0:
        assert M_BRANCH.encode() in blob
    gate.release("x")


def test_json_redaction_covers_nested_records(monkeypatch):
    from nodus import policy

    doc = {"spec": {"argv": ["x"], "cwd": "/a", "name": "keep", "provenance": {"git": {"branch": "b"}, "host": "h"}},
           "status": {"evidence": ["e"], "state": "running"}, "attempts": [{"exit": {"completion": {"path": "p"}}}]}
    assert policy.redact(doc) is doc  # off: untouched
    monkeypatch.setenv("NODUS_PROGRESS_ONLY", "1")
    r = policy.redact(doc)
    assert r["spec"]["name"] == "keep" and r["status"]["state"] == "running" and r["spec"]["provenance"]["host"] == "h"
    assert json.dumps(r).count(policy.HIDDEN) == 5 and "branch" not in json.dumps(r)
