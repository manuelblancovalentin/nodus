"""`nodus adopt --no-log`: nodus never looks for, records, links or reads an observed process's output.

Every process is a synthetic one the test starts, writing a synthetic secret to stdout and stderr
and to a log file whose *name* is also sensitive (it names a study arm). After each scenario the
whole store is searched byte for byte, and so is every view (CLI text and JSON, the Python API,
notifications, the blinded view), so a new place that copied the output or its path would fail
here. The control test shows the same search finds the secret without --no-log.
"""

import json
import os
import sys

import pytest

from nodus import api
from nodus import milestones as MS
from nodus import states as S
from nodus.adoption import AdoptError, adopt, check_completion, check_progress

from .conftest import TIERS, nodus as run_cli, wait_for

SECRET = "SYNTHETIC-RESULT-7f3a91"  # stands for a result-bearing line in a blinded experiment
LOGNAME = "arm-B-responders.log"  # a log file whose name alone is sensitive


def _target(gate, name="t"):
    """A script file that prints the secret: the secret is in its output, not in its command line
    (nodus records the command line even with --no-log; see test_what_no_log_does_not_hide)."""
    script = gate.d / f"{name}.sh"
    script.write_text(f"echo 'stdout {SECRET}'\necho 'stderr {SECRET}' >&2\n{gate.cmd(name)}\n"
                      "echo '{\"status\": \"completed\"}' > done.json\n")
    return f"exec sh {script}"


def _store_bytes(home: str) -> bytes:
    """Every byte nodus keeps in the store, following no links (a link's target name counts)."""
    out = []
    for d, _, files in os.walk(home):
        for f in files:
            p = os.path.join(d, f)
            if os.path.islink(p):
                out.append(os.readlink(p).encode())
            else:
                try:
                    with open(p, "rb") as fh:
                        out.append(fh.read())
                except OSError:
                    pass
    return b"\n".join(out)


def _views(home: str, jid: int) -> str:
    """What a person or a program can see of the job, by every route."""
    cmds = [("show", str(jid)), ("show", "--json", str(jid)), ("logs", str(jid)), ("ls", "-a", "--json"),
            ("observations", "--json"), ("notify", "ls", "--all", "--json"), ("blinded", "--json")]
    return "\n".join(run_cli(*c, home=home).stdout + run_cli(*c, home=home).stderr for c in cmds)


def _no_trace(home: str, jid: int) -> None:
    blob = _store_bytes(home)
    assert SECRET.encode() not in blob, "the output reached the store"
    assert LOGNAME.encode() not in blob, "the log's path reached the store"
    seen = _views(home, jid)
    assert SECRET not in seen and LOGNAME not in seen


@pytest.mark.parametrize("tier", TIERS)
def test_no_log_keeps_output_and_its_path_out_of_the_store_and_every_view(store, spawn, gate, tier, tmp_path):
    run_cli("notify", "on", home=store.home, check=True)
    pid, log = spawn(_target(gate), log=LOGNAME)
    gate.ready("t")
    assert SECRET in open(log).read()  # the process did write it
    jid = adopt(store, pid, project="blind", name="exp", tier=tier, no_log=True,
                completion=check_completion(str(tmp_path / "done.json"), None))
    out = run_cli("logs", str(jid), home=store.home, check=True).stdout
    assert "not recorded" in out and "--no-log" in out
    _no_trace(store.home, jid)
    gate.release("t")
    st = api.wait([jid], store, timeout=30)[jid]
    assert st["state"] == S.SUCCEEDED  # the outcome still comes from the completion record
    _no_trace(store.home, jid)
    # what --no-log does NOT hide: the command line and the working directory (documented)
    spec = store.spec(jid)
    assert spec["observe"]["no_log"] and spec["cwd"] == str(tmp_path) and spec["argv"]
    assert "not recorded (adopted with --no-log)" in run_cli("show", str(jid), home=store.home).stdout


def test_control_without_no_log_the_same_search_finds_the_output(store, spawn, gate, tmp_path):
    pid, _ = spawn(_target(gate), log=LOGNAME)
    gate.ready("t")
    jid = adopt(store, pid, project="open", name="exp")
    assert LOGNAME.encode() in _store_bytes(store.home)  # the path is recorded and linked
    assert SECRET in run_cli("logs", str(jid), home=store.home).stdout
    gate.release("t")


def test_no_log_is_kept_for_later_attempts_and_refuses_log_readers(store, spawn, gate, tmp_path):
    pid, _ = spawn(_target(gate, "a"), log=LOGNAME)
    gate.ready("a")
    with pytest.raises(AdoptError, match="contradict"):
        adopt(store, pid, project="blind", name="x", no_log=True, log=str(tmp_path / LOGNAME))
    with pytest.raises(AdoptError, match="reads the process's log"):
        adopt(store, pid, project="blind", name="x", no_log=True, progress=check_progress("tqdm"))
    with pytest.raises(AdoptError, match="reads the process's log"):
        adopt(store, pid, project="blind", name="x", no_log=True, progress=check_progress(regex=r"(?P<pct>\d+)%"))
    assert not store.db.execute("SELECT id FROM jobs").fetchall()  # a refusal records nothing
    jid = adopt(store, pid, project="blind", name="exp", external_id="run-1", no_log=True)
    gate.release("a")
    api.wait([jid], store, timeout=30)

    # a resumed run, found by its external id, with no --no-log given: still not recorded
    p2, _ = spawn(_target(gate, "b"), log="second-" + LOGNAME)
    gate.ready("b")
    with pytest.raises(AdoptError, match="adopted with --no-log"):
        adopt(store, p2, project="blind", external_id="run-1", log=str(tmp_path / ("second-" + LOGNAME)))
    with pytest.raises(AdoptError, match="reads the process's log"):
        adopt(store, p2, project="blind", external_id="run-1", progress=check_progress("tqdm"))
    assert adopt(store, p2, project="blind", external_id="run-1") == jid
    la = json.load(open(os.path.join(store.attempt_dir(jid, 2), "launch.json")))["adopt"]
    assert la["no_log"] and la["log"] is None and la["logs"] == [] and la["output"] is None
    _no_trace(store.home, jid)
    gate.release("b")


def test_progress_from_its_own_file_still_works_with_no_log(store, spawn, tmp_path):
    (tmp_path / "snap.py").write_text(
        "import json, os, sys, time\n"
        f"print('{SECRET}'); sys.stdout.flush()\n"
        "for e in range(1, 5):\n"
        "    json.dump({'epoch': e, 'epochs': 4}, open('s.tmp', 'w'))\n"
        "    os.replace('s.tmp', 'state.json')\n"
        "    time.sleep(0.3)\n"
        "time.sleep(120)\n")
    pid, _ = spawn(f"exec {sys.executable} snap.py", log=LOGNAME)
    prog = check_progress(file=str(tmp_path / "state.json"), mapping="done=epoch,total=epochs")
    jid = adopt(store, pid, project="blind", name="snap", progress=prog, no_log=True)
    wait_for(lambda: (MS.summary(store, jid) or {}).get("fraction") == 1.0, 20)
    _no_trace(store.home, jid)


def test_cli_no_log_dry_run_and_scan_show_no_output_paths(store, spawn, gate):
    pid, _ = spawn(_target(gate), log=LOGNAME)
    gate.ready("t")
    dry = run_cli("adopt", str(pid), "-n", "exp", "--no-log", "--dry-run", home=store.home, check=True).stdout
    assert "not recorded (--no-log)" in dry and LOGNAME not in dry
    scan = run_cli("adopt", "--scan", "--all", "--no-log", "--json", home=store.home, check=True).stdout
    row = next(r for r in json.loads(scan) if r["pid"] == pid)
    assert "stdout" not in row and "stderr" not in row and LOGNAME not in scan
    text = run_cli("adopt", "--scan", "--all", "--no-log", home=store.home, check=True).stdout
    assert LOGNAME not in text
    assert LOGNAME in run_cli("adopt", "--scan", "--all", home=store.home).stdout  # control
    r = run_cli("adopt", str(pid), "-n", "exp", "--no-log", "--progress-from", "tqdm", home=store.home)
    assert r.returncode != 0 and "--progress-file" in r.stderr
    jid = int(json.loads(run_cli("adopt", str(pid), "-n", "exp", "--no-log", "--json",
                                 home=store.home, check=True).stdout)["id"])
    _no_trace(store.home, jid)
    gate.release("t")


def test_python_api_no_log(home, spawn, gate):
    import nodus

    pid, _ = spawn(_target(gate), log=LOGNAME)
    gate.ready("t")
    with nodus.JobManager(home=home, project="blind"):
        j = nodus.adopt(pid, name="exp", no_log=True)
        assert "not recorded" in j.logs()
    _no_trace(home, int(j))
    gate.release("t")


def test_what_no_log_does_not_hide(store, spawn, gate):
    """--no-log is not confidentiality: a result in the command line or the working directory is
    recorded and shown (and, on Linux, other users can usually read any process's command line)."""
    pid, _ = spawn(f"exec sh -c 'echo; {gate.cmd('t')}; true' sh {SECRET}", log=LOGNAME)
    gate.ready("t")
    jid = adopt(store, pid, project="blind", name="exp", no_log=True)
    assert SECRET in " ".join(store.spec(jid)["argv"])
    assert SECRET in run_cli("show", str(jid), home=store.home).stdout
    assert LOGNAME.encode() not in _store_bytes(store.home)  # the log's path still isn't
    gate.release("t")

