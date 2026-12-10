"""Observing processes nodus did not start (`nodus adopt`).

Every process here is a disposable one the test starts itself (orphaned, like `nohup ... &`), and
the fixture kills what is left of them. The acceptance tests at the end check that an observed
process is never affected by any nodus operation.
"""

import json
import os
import signal
import subprocess
import sys
import time

import pytest

import nodus
from nodus import _shim as proc
from nodus import api
from nodus import milestones as MS
from nodus import monitor as M
from nodus import states as S
from nodus.adoption import AdoptError, adopt, check_completion, check_progress
from nodus.scheduler import tick
from nodus.store import Store

from .conftest import TIERS, nodus as run_cli, wait_for


@pytest.fixture
def spawn(tmp_path):
    """Start `( SCRIPT ) > LOG &` detached from the test (orphaned); returns (pid, log path)."""
    started = []

    def start(script: str, log: str = "out.log"):
        path = tmp_path / log
        r = subprocess.run(["sh", "-c", f"( {script} ) >{path} 2>&1 </dev/null & echo $!"], cwd=tmp_path, start_new_session=True,
                           capture_output=True, text=True, check=True)  # (`cd && (..) &` would give a wrapper's pid)
        pid = int(r.stdout.strip())
        wait_for(lambda: proc.proc_stat(pid) is not None)  # /proc says ESRCH while it execs
        time.sleep(0.2)
        started.append((pid, wait_for(lambda: proc.starttime(pid))))
        return pid, str(path)

    yield start
    for pid, st in started:  # only what this test started, verified by start time
        for p, s in [(pid, st)] + proc.descendants(pid):
            proc.signal_verified(p, s, signal.SIGKILL)


def py(code: str) -> str:
    return f"{sys.executable} -c \"{code}\""


def python_of(pid: int) -> int:
    """The python process of a spawned script: the subshell itself if it exec'd, else its child."""
    def find():
        for p in [pid] + [d for d, _ in proc.descendants(pid)]:
            try:
                if b"python" in open(f"/proc/{p}/cmdline", "rb").read():
                    return p
            except OSError:
                pass
        return None
    return wait_for(find)


def ended(store, jid, timeout=30):
    return api.wait([jid], store, timeout=timeout)[jid]


# --------------------------------------------------------------------------- outcomes


@pytest.mark.parametrize("tier", TIERS)
def test_success_check_decides_and_dependents_follow(store, spawn, tier, tmp_path):
    pid, log = spawn(f"echo hello; {py('import time; time.sleep(2)')}; touch out")
    jid = adopt(store, pid, project="ad", name="train", check="test -f out", tier=tier)
    st = store.refresh(jid)
    assert st["state"] == S.RUNNING and store.ref_of(jid) == "@ad/train"
    spec = store.spec(jid)
    assert spec["observed"] and spec["cwd"] == str(tmp_path) and spec["slots"] == 0
    intent = json.load(open(os.path.join(store.attempt_dir(jid, 1), "intent.json")))
    assert intent["origin"] == "observe" and intent["observed"]["pid"] == pid
    assert intent["observed"]["boot_id"] == proc.boot_id() and intent["observed"]["hostname"]
    assert pid in {p["pid"] for p in M.job_processes(store, jid)}
    down = api.submit(["true"], store=store, project="ad", name="down", after=[jid], tier="detached")
    assert store.refresh(down)["state"] == S.WAITING
    res = api.wait([jid, down], store, timeout=30)
    assert res[jid]["state"] == S.SUCCEEDED and "success check passed" in res[jid]["evidence"][0]
    assert res[down]["state"] == S.SUCCEEDED
    assert "hello" in run_cli("logs", "@ad/train", home=store.home, check=True).stdout


def test_disappearing_is_never_success(store, spawn):
    pid, _ = spawn(py("import time; time.sleep(0.5)"))
    jid = adopt(store, pid, project="ad", name="gone")
    down = api.submit(["true"], store=store, project="ad", after=[jid], tier="detached")
    st = ended(store, jid)
    assert st["state"] == S.UNKNOWN and "ending is not success" in st["evidence"][0]
    tick(store)
    assert store.refresh(down)["state"] == S.WAITING  # neither run nor ruled out: nothing is established
    with pytest.raises(ValueError, match="never runs or restarts"):
        api.rerun(jid, store)
    assert api.resolve(jid, S.SUCCEEDED, "outputs checked by hand", store)["state"] == S.SUCCEEDED
    assert ended(store, down)["state"] == S.SUCCEEDED


def test_failed_check(store, spawn):
    pid, _ = spawn(py("import time; time.sleep(0.5)"))
    jid = adopt(store, pid, project="ad", name="bad", check="echo missing output; exit 3")
    down = api.submit(["true"], store=store, project="ad", after=[jid], tier="detached")
    res = api.wait([jid, down], store, timeout=30)
    assert res[jid]["state"] == S.FAILED and "exit 3" in res[jid]["evidence"][0]
    assert any("missing output" in e for e in res[jid]["evidence"])
    assert res[down]["state"] == S.DEPENDENCY_FAILED


@pytest.mark.parametrize("record,expected,why", [
    ({"exit_code": 0}, S.SUCCEEDED, "exit code 0"),
    ({"returncode": 2}, S.FAILED, "exit code 2"),
    ({"status": "Completed"}, S.SUCCEEDED, "status 'Completed'"),
    ({"status": "error"}, S.FAILED, "status 'error'"),
    ({"result": {"state": "ok"}}, S.SUCCEEDED, "status 'ok'"),  # with --completion-map status=result.state
    ({"note": "nothing useful"}, S.UNKNOWN, "no exit code or known status"),
    (None, S.UNKNOWN, "not found"),
    ("stale", S.UNKNOWN, "older than the process"),
])
def test_completion_records(store, spawn, tmp_path, record, expected, why):
    done = tmp_path / "done.json"
    if record == "stale":
        done.write_text('{"exit_code": 0}')
        os.utime(done, (time.time() - 3600, time.time() - 3600))
        script = py("import time; time.sleep(0.5)")
    elif record is None:
        script = py("import time; time.sleep(0.5)")
    else:
        script = f"{py('import time; time.sleep(0.5)')}; echo '{json.dumps(record)}' > done.json"
    pid, _ = spawn(script)
    mapping = "status=result.state" if record and "result" in record else None
    jid = adopt(store, pid, project="ad", completion=check_completion(str(done), mapping))
    st = ended(store, jid)
    assert st["state"] == expected
    assert why in " ".join(st["evidence"])


# --------------------------------------------------------------------------- identity and attempts


def test_resumed_run_is_a_new_attempt_of_the_same_job(store, spawn, tmp_path):
    p1, _ = spawn(py("import time; time.sleep(0.5)"))
    jid = adopt(store, p1, project="ad", name="train", check="test -f ckpt-final")
    assert ended(store, jid)["state"] == S.FAILED  # stopped at a checkpoint, not finished
    plain = api.submit(["true"], store=store, project="ad", tier="detached")
    p2, _ = spawn(f"{py('import time; time.sleep(0.5)')}; touch ckpt-final", log="resume.log")
    with pytest.raises(AdoptError, match="not an observed job"):
        adopt(store, p2, job=plain)
    assert adopt(store, p2, job=jid) == jid
    st = ended(store, jid)
    assert st["state"] == S.SUCCEEDED and store.attempts(jid) == [1, 2]
    pids = [json.load(open(os.path.join(store.attempt_dir(jid, n), "intent.json")))["observed"]["pid"]
            for n in (1, 2)]
    assert pids == [p1, p2]  # the history is kept per attempt
    shown = run_cli("show", "@ad/train", home=store.home, check=True).stdout
    assert f"observed pid {p1}" in shown and f"observed pid {p2}" in shown
    assert json.loads(run_cli("stats", "--json", "-p", "ad", home=store.home).stdout)[0]["attempts"] >= 2


def test_watching_again_after_the_watcher_stopped(store, spawn):
    pid, _ = spawn(py("import time; time.sleep(60)"))
    start = proc.starttime(pid)
    jid = adopt(store, pid, project="ad", name="w", tier="detached")
    sh = json.load(open(os.path.join(store.attempt_dir(jid, 1), "shim.json")))
    proc.signal_verified(sh["shim"]["pid"], sh["shim"]["starttime"], signal.SIGTERM)  # e.g. a shutdown
    st = wait_for(lambda: (s := store.refresh(jid))["state"] == S.RUNNING_UNSUPERVISED and s)
    assert "not touched" in st["evidence"][0] and proc.is_alive(pid, start)
    with pytest.raises(AdoptError, match="already belongs"):
        adopt(store, pid, project="ad")  # as a different job
    assert adopt(store, pid, job=jid) == jid  # the same process, watched again: attempt 2
    assert store.refresh(jid)["state"] == S.RUNNING and store.attempts(jid) == [1, 2]
    assert proc.is_alive(pid, start)


def test_a_reused_pid_is_not_the_observed_process(store, spawn):
    from nodus import launch as L

    pid, _ = spawn(py("import time; time.sleep(30)"))
    jid = adopt(store, pid, project="ad", name="r")
    api.unobserve([jid], store)
    rec = json.load(open(os.path.join(store.attempt_dir(jid, 1), "launch.json")))["adopt"]
    rec = dict(rec, starttime=rec["starttime"] + 1)  # same PID, different process
    L.launch(store, jid, store.spec(jid), observe=rec)
    st = ended(store, jid)
    assert st["state"] == S.UNKNOWN and "already gone when watching started" in st["evidence"][0]
    assert proc.is_alive(pid, None)


# --------------------------------------------------------------------------- progress


def test_progress_from_its_log(store, spawn, tmp_path):
    (tmp_path / "bar.py").write_text(
        "import sys, time\n"
        "for i in range(11):\n"
        "    sys.stderr.write('\\rtrain:  %d%%|##   | %d/10 [00:01<00:02, 4it/s]' % (i * 10, i))\n"
        "    sys.stderr.flush()\n"
        "    time.sleep(0.25)\n"
        "time.sleep(5)\n")
    pid = python_of(spawn(f"{sys.executable} bar.py")[0])
    jid = adopt(store, pid, project="ad", name="bar", progress=check_progress("tqdm"))
    wait_for(lambda: ((MS.summary(store, jid) or {}).get("fraction") or 0) >= 0.9, 20)
    pg = MS.summary(store, jid)
    assert pg["milestones"][0]["count"].endswith("/10") and pg["message"] == "train"

    p2, _ = spawn("for i in 1 2 3 4; do echo \"epoch $i of 4 loss=0.$i\"; sleep 0.2; done; sleep 5", log="b.log")
    j2 = adopt(store, p2, project="ad", name="rx",
               progress=check_progress(regex=r"epoch (?P<done>\d+) of (?P<total>\d+)"))
    wait_for(lambda: (MS.summary(store, j2) or {}).get("fraction") == 1.0, 20)


def test_progress_from_a_json_snapshot_with_a_mapping(store, spawn, tmp_path):
    (tmp_path / "snap.py").write_text(
        "import json, os, time\n"
        "for e in range(1, 6):\n"
        "    json.dump({'state': {'epoch': e, 'phase': 'train'}, 'cfg': {'epochs': 5}}, open('s.tmp', 'w'))\n"
        "    os.replace('s.tmp', 'state.json')\n"  # atomic snapshot
        "    time.sleep(0.3)\n"
        "time.sleep(5)\n")
    pid = python_of(spawn(f"{sys.executable} snap.py")[0])
    prog = check_progress(file=str(tmp_path / "state.json"), mapping="done=state.epoch,total=cfg.epochs,step=state.phase")
    jid = adopt(store, pid, project="ad", name="snap", progress=prog)
    wait_for(lambda: (MS.summary(store, jid) or {}).get("fraction") == 1.0, 20)
    assert MS.summary(store, jid)["milestones"][0]["name"] == "train"


def test_progress_from_jsonl_events_with_percent(store, spawn, tmp_path):
    ev = tmp_path / "events.jsonl"
    ev.write_text('{"kind": "start", "pct": 0}\n')  # history before adoption is read too
    pid, _ = spawn("for p in 25 50 75; do echo \"{\\\"pct\\\": $p, \\\"msg\\\": \\\"at $p\\\"}\" >> events.jsonl; "
                   "sleep 0.3; done; sleep 5")
    prog = check_progress(file=str(ev), mapping="percent=pct,message=msg")
    jid = adopt(store, pid, project="ad", name="ev", progress=prog)
    wait_for(lambda: (MS.summary(store, jid) or {}).get("fraction") == 0.75, 20)
    assert MS.summary(store, jid)["message"] == "at 75"
    with pytest.raises(AdoptError, match="unknown field"):
        check_progress(file=str(ev), mapping="epochs=x")
    with pytest.raises(AdoptError, match="one progress source"):
        check_progress("tqdm", file=str(ev))


def test_inherited_eta_for_a_job_waiting_on_an_observed_one(store, spawn, tmp_path):
    (tmp_path / "slow.py").write_text(
        "import json, os, time\n"
        "for e in range(1, 200):\n"
        "    json.dump({'done': e, 'total': 400}, open('p.tmp', 'w')); os.replace('p.tmp', 'p.json')\n"
        "    time.sleep(0.05)\n"
        "time.sleep(60)\n")
    pid = python_of(spawn(f"{sys.executable} slow.py")[0])
    jid = adopt(store, pid, project="ad", name="slow", progress=check_progress(file=str(tmp_path / "p.json")))
    down = api.submit(["true"], store=store, project="ad", name="next", after=[jid], tier="detached")
    time.sleep(3)
    soon = MS.start_eta(store, down, time.time())
    assert soon is not None and soon > 0
    assert "can start in ~" in run_cli("show", str(down), home=store.home, check=True).stdout
    api.cancel([down], store)


# --------------------------------------------------------------------------- refusals, slots, scan, API


def test_refusals(store, spawn):
    with pytest.raises(AdoptError, match="no running process"):
        adopt(store, 2 ** 22 + 12345, project="ad")
    if os.stat("/proc/1").st_uid != os.getuid():
        with pytest.raises(AdoptError, match="another user"):
            adopt(store, 1, project="ad")
    with pytest.raises(AdoptError, match="this command or one of its parents"):
        adopt(store, os.getpid(), project="ad")
    j = api.submit(["sleep", "30"], store=store, project="ad", tier="detached", grace=1)
    wait_for(lambda: store.refresh(j)["state"] == S.RUNNING)
    jp = json.load(open(os.path.join(store.attempt_dir(j, 1), "shim.json")))["job"]["pid"]
    with pytest.raises(AdoptError, match="already belongs to job"):
        adopt(store, jp, project="ad")
    pid, _ = spawn(py("import time; time.sleep(30)"))
    jid = adopt(store, pid, project="ad", name="once")
    with pytest.raises(AdoptError, match="still observing"):
        adopt(store, pid, job=jid)
    r = run_cli("--read-only", "adopt", str(pid), home=store.home)
    assert r.returncode == 2 and "read-only mode" in r.stderr
    api.cancel([j], store)


def test_observing_takes_no_slot_unless_asked(home, spawn):
    pid, _ = spawn(py("import time; time.sleep(30)"))
    p2, _ = spawn(py("import time; time.sleep(30)"), log="2.log")
    with nodus.JobManager(home, project="sl", tier="detached"):
        nodus.set_slots(1)
        nodus.adopt(pid, name="free")
        j = nodus.submit(["true"], name="j")
        assert j.wait(timeout=20)["state"] == S.SUCCEEDED  # the observed process took no slot
        nodus.adopt(p2, name="counted", slots=1)
        k = nodus.submit(["true"], name="k")
        assert k.state == S.WAITING and "1/1 in use" in k.queue
        k.cancel()


def test_dry_run_and_scan(store, spawn, tmp_path):
    pid, _ = spawn(py("import time; time.sleep(30)"))
    r = run_cli("adopt", str(pid), "-n", "dry", "-p", "ad", "--dry-run", home=store.home, check=True)
    assert "would observe" in r.stdout and "nothing (it will end as unknown)" in r.stdout
    assert store.db.execute("SELECT COUNT(*) FROM jobs").fetchone()[0] == 0
    # under a CI runner the workloads sit in its .service cgroup, which the default scan hides
    every = ["--all"] if open("/proc/self/cgroup").read().strip().endswith(".service") else []

    def scan():
        out = run_cli("adopt", "--scan", "--json", *every, home=store.home, check=True).stdout
        return {x["pid"]: x for x in json.loads(out)}

    rows = scan()
    assert pid in rows or python_of(pid) in rows
    w, _ = spawn("while true; do sleep 1; done", log="w.log")
    wait_for(lambda: proc.descendants(w))
    assert scan()[w]["waiting"] is True
    out = run_cli("adopt", str(pid), "-n", "real", "-p", "ad", home=store.home)
    assert out.returncode == 0 and "never signals it" in out.stdout, out.stderr
    assert pid not in scan()  # observed now


def test_python_api(home, spawn):
    pid, _ = spawn(py("import time; time.sleep(30)"))
    with nodus.JobManager(home, project="ad", tier="detached"):
        j = nodus.adopt(pid, name="py", check="true")
        assert j.state == S.RUNNING and "@ad/py" in repr(j)
        assert "not cancelled" in j.cancel()
        assert "no longer observed" in j.unobserve()
        assert j.state == S.UNKNOWN and proc.is_alive(pid, None)
        api.archive([int(j)], Store(home))


# --------------------------------------------------------------------------- acceptance: never affected

SENTINEL = r'''
import json, os, signal, subprocess, sys, time
d, role = sys.argv[1], sys.argv[2]
def note(sig, frame):
    with open(os.path.join(d, "signals-" + role), "a") as f:
        f.write(signal.Signals(sig).name + "\n")
for s in signal.valid_signals():
    if s in (signal.SIGKILL, signal.SIGSTOP, signal.SIGCHLD):
        continue
    try:
        signal.signal(s, note)
    except (OSError, ValueError, RuntimeError):
        pass
child = subprocess.Popen([sys.executable, __file__, d, "child"]) if role == "main" else None
i = 0
while not os.path.exists(os.path.join(d, "finish")):
    i += 1
    with open(os.path.join(d, "beat-" + role), "w") as f:
        f.write(str(i))
    if role == "main":
        json.dump({"epoch": min(i, 1000), "epochs": 1000}, open(os.path.join(d, "s.tmp"), "w"))
        os.replace(os.path.join(d, "s.tmp"), os.path.join(d, "state.json"))
    time.sleep(0.1)
if child:
    child.wait()
    json.dump({"result": {"rc": 0}}, open(os.path.join(d, "c.tmp"), "w"))
    os.replace(os.path.join(d, "c.tmp"), os.path.join(d, "done.json"))
'''


def snapshot(pid: int) -> dict:
    """Everything nodus could conceivably change about a process."""
    stat = open(f"/proc/{pid}/stat", "rb").read()
    rest = stat[stat.rfind(b")") + 2:].split()
    status = dict(ln.split(":", 1) for ln in open(f"/proc/{pid}/status") if ":" in ln)
    return {
        "ppid": rest[1], "pgid": rest[2], "sid": rest[3], "nice": rest[16], "start": rest[19],
        "policy": rest[38] if len(rest) > 38 else None,
        "cpus": status["Cpus_allowed_list"].strip(), "sigblk": status["SigBlk"].strip(),
        "sigign": status["SigIgn"].strip(), "sigpnd": status["ShdPnd"].strip(), "uid": status["Uid"].strip(),
        "limits": open(f"/proc/{pid}/limits").read(), "environ": open(f"/proc/{pid}/environ", "rb").read(),
        "cgroup": open(f"/proc/{pid}/cgroup").read(), "oom": open(f"/proc/{pid}/oom_score_adj").read(),
    }


class Sentinel:
    def __init__(self, spawn, tmp_path):
        self.d = tmp_path
        (tmp_path / "sentinel.py").write_text(SENTINEL)
        sh, _ = spawn(f"{sys.executable} sentinel.py {tmp_path} main", log="sentinel.log")
        self.pid = python_of(sh)
        self.kid = wait_for(lambda: next((p for p, _ in proc.descendants(self.pid)), None))
        wait_for(lambda: (tmp_path / "beat-child").exists())
        self.before = {p: snapshot(p) for p in (self.pid, self.kid)}

    def beats(self):
        return tuple(int((self.d / f"beat-{r}").read_text() or 0) for r in ("main", "child"))  # rewritten in place

    def assert_untouched(self, what: str):
        b0 = self.beats()
        wait_for(lambda: all(x > y for x, y in zip(self.beats(), b0)), 10)  # it keeps working (on a loaded host too)
        for p, snap in self.before.items():
            st = proc.proc_stat(p)
            assert st is not None and st[4] not in "TtZX", f"{what}: process {p} is {st}"
            assert snapshot(p) == snap, f"{what}: process {p} was changed"
        for r in ("main", "child"):
            f = self.d / f"signals-{r}"
            assert not f.exists(), f"{what}: the {r} process received {f.read_text().split()}"


@pytest.mark.parametrize("tier", TIERS)
def test_acceptance_nothing_in_nodus_affects_an_observed_process(home, spawn, tmp_path, tier):
    from .test_tui import drive

    s = Sentinel(spawn, tmp_path)
    st = Store(home)
    jid = adopt(st, s.pid, project="acc", name="sentinel", tier=tier,
                completion=check_completion(str(tmp_path / "done.json"), "exit_code=result.rc"),
                progress=check_progress(file=str(tmp_path / "state.json"), mapping="done=epoch,total=epochs"))
    s.assert_untouched("adopting it")
    other = api.submit(["sleep", "60"], store=st, project="acc", name="ordinary", tier="detached", grace=1)
    wait_for(lambda: st.refresh(other)["state"] == S.RUNNING)

    res = dict(api.cancel([jid], st))
    assert "not cancelled" in res[jid]
    s.assert_untouched("api.cancel")
    project_ids = [r["id"] for r in st.db.execute("SELECT id FROM jobs WHERE project='acc'")]
    res = dict(api.cancel(project_ids, st))  # bulk, project-wide
    assert "not cancelled" in res[jid] and ended(st, other)["state"] == S.CANCELLED
    s.assert_untouched("project-wide cancel")
    for cmd in (["cancel", "@acc/sentinel"], ["cancel", str(jid)], ["rerun", str(jid)], ["priority", "9", str(jid)],
                ["archive", str(jid)], ["resolve", "--as", "failed", str(jid)], ["tick"], ["slots", "1"],
                ["slots", "off"], ["ls"], ["show", str(jid)], ["stats"], ["reindex"]):
        run_cli(*cmd, home=home)
        s.assert_untouched(f"nodus {' '.join(cmd)}")
    for _ in range(5):
        tick(st)
    st.reindex()
    s.assert_untouched("ticks and reindex")
    with pytest.raises(ValueError):
        api.rerun(jid, st)
    assert "not changed" in api.set_priority([jid], 5, st)[0][1]
    s.assert_untouched("api.rerun / api.set_priority")

    async def steps(app, pilot):
        t = app.query_one("#jobs")
        t.move_cursor(row=app.row_keys.index("p:acc"))  # the whole project
        await pilot.press("k")
        await pilot.pause(0.2)
        await pilot.press("y")
        await pilot.pause(0.3)
        t.move_cursor(row=app.row_keys.index(f"j:{jid}"))
        for key in ("k", "y", "r", "right_square_bracket", "d", "y", "t"):
            await pilot.press(key)
            await pilot.pause(0.15)
        return True

    assert drive(st, steps)  # ...and the panel shuts down at the end
    s.assert_untouched("the panel: cancel project, cancel, rerun, priority, archive, tick, shutdown")

    # nodus "restarts": its watcher goes away (shutdown, unit stop), new store handles, ticks
    intent = json.load(open(os.path.join(st.attempt_dir(jid, 1), "intent.json")))
    if intent.get("unit"):
        subprocess.run(["systemctl", "--user", "stop", intent["unit"]], check=True, timeout=60)
    else:
        sh = json.load(open(os.path.join(st.attempt_dir(jid, 1), "shim.json")))
        proc.signal_verified(sh["shim"]["pid"], sh["shim"]["starttime"], signal.SIGTERM)
    wait_for(lambda: st.refresh(jid)["state"] == S.RUNNING_UNSUPERVISED)
    st.close()
    st = Store(home)
    tick(st)
    assert "not cancelled" in dict(api.cancel([jid], st))[jid]  # also while unwatched
    s.assert_untouched("watcher stopped, store reopened, cancel while unwatched")
    assert adopt(st, s.pid, job=jid) == jid  # watched again
    api.unobserve([jid], st)
    s.assert_untouched("unobserve")
    assert adopt(st, s.pid, job=jid) == jid

    (tmp_path / "finish").touch()  # the owner ends it; its completion record says how
    final = ended(st, jid)
    assert final["state"] == S.SUCCEEDED and "exit code 0" in final["evidence"][0]
    for r in ("main", "child"):
        assert not (tmp_path / f"signals-{r}").exists()
    assert MS.summary(st, jid)["fraction"] == 1.0


def test_acceptance_bulk_cancel_in_python_spares_observed(home, spawn, tmp_path):
    """The same through the Python API's bulk cancel, independent of any UI mode."""
    s = Sentinel(spawn, tmp_path)
    with nodus.JobManager(home, project="acc2", tier="detached"):
        j = nodus.adopt(s.pid, name="s")
        o = nodus.submit(["sleep", "60"], name="o", grace=1)
        res = dict(nodus.cancel(nodus.jobs()))
        assert "not cancelled" in res[int(j)] and o.wait(timeout=20)["state"] == S.CANCELLED
    s.assert_untouched("nodus.cancel(nodus.jobs())")
