"""The gate for observing real projects' processes: separation from execution, identity edge
cases, evidence-only outcomes, accounting, the blinded view and local notifications.

Every process is a disposable synthetic one started by the test, in an isolated store.
"""

import hashlib
import json
import os
import signal
import subprocess
import sys
import time

import pytest

import nodus
from nodus import _shim as proc
from nodus import adoption as A
from nodus import api
from nodus import blinded
from nodus import events
from nodus import states as S
from nodus.adoption import AdoptError, adopt, check_completion, check_progress
from nodus.jobspec import task_spec
from nodus.store import Store

from .conftest import TIERS, nodus as run_cli, wait_for
from .test_adopt import py, python_of

SRC = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")


def queued(store, project="q"):
    """A runnable job that is waiting only because no admission has run since it was created."""
    return store.create_job(task_spec(argv=["true"], display="true", cwd="/", project=project, name="queued",
                                      env={}, tier="detached"))


def no_tick_running(home, timeout=30):
    """Wait until no admission pass for this store is running (an ended job's supervisor starts
    one in the background, which may come after the job looks ended)."""
    def idle():
        for pid in os.listdir("/proc"):
            if not pid.isdigit():
                continue
            try:
                cmd = open(f"/proc/{pid}/cmdline", "rb").read().split(b"\0")
            except OSError:
                continue
            if b"tick" in cmd and home.encode() in cmd:
                return False
        return True
    wait_for(idle, timeout)


def ended(store, jid, timeout=30):
    """Wait for an observation to settle by refreshing only: unlike api.wait, never ticks."""
    return wait_for(lambda: (st := store.refresh(jid))["state"] not in S.ACTIVE and st, timeout)


def digest(path) -> str:
    h = hashlib.sha256()
    for d, dirs, files in sorted(os.walk(path)):
        dirs.sort()
        for f in sorted(files):
            p = os.path.join(d, f)
            h.update(p.encode())
            try:
                with open(p, "rb") as fh:
                    h.update(fh.read())
            except OSError:
                pass
    return h.hexdigest()


# --------------------------------------------------------------------------- API surface


def test_adopt_stays_callable_after_module_imports():
    code = ("import nodus, nodus.adoption, nodus.session, nodus.events, nodus.blinded, nodus.api\n"
            "from nodus import adoption, events, blinded, session\n"
            "import importlib; importlib.import_module('nodus.adoption')\n"
            "assert callable(nodus.adopt) and nodus.adopt is session.adopt, nodus.adopt\n"
            "for n in ('observations', 'unobserve', 'blinded_view', 'notifications', 'acknowledge'):\n"
            "    assert callable(getattr(nodus, n)) and getattr(nodus, n) is getattr(session, n), n\n"
            "print('ok')\n")
    r = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True,
                       env=dict(os.environ, PYTHONPATH=SRC))
    assert r.stdout.strip() == "ok", r.stderr


def test_register_list_inspect_forget_in_cli_and_python(home, spawn, tmp_path):
    pid, _ = spawn(py("import time; time.sleep(30)"))
    r = run_cli("adopt", str(pid), "-p", "ops", "-n", "w", "--external-id", "E1", "--external-attempt", "a1",
                home=home)
    assert r.returncode == 0 and "nodus unobserve" in r.stdout, r.stderr
    rows = json.loads(run_cli("observations", "--json", home=home, check=True).stdout)
    assert len(rows) == 1 and rows[0]["external_id"] == "E1" and rows[0]["attempts"][0]["external_attempt"] == "a1"
    assert rows[0]["attempts"][0]["pid"] == pid and rows[0]["attempts"][0]["process_alive"]
    text = run_cli("observations", home=home, check=True).stdout
    assert "E1/a1" in text and "being watched" in text
    show = run_cli("show", "@ops/w", home=home, check=True).stdout
    assert "never signalled, scheduled or retried" in show and "depends    none" in show
    with nodus.JobManager(home, project="ops"):
        (o,) = nodus.observations()
        assert o["job"] == rows[0]["job"]
        j = nodus.job("w")
        assert j.observation["attempts"][0]["pid"] == pid
        assert "no longer observed" in dict(nodus.unobserve(j))[int(j)]
    assert proc.is_alive(pid, None)
    assert json.loads(run_cli("observations", "--active", "--json", home=home, check=True).stdout) == []


# --------------------------------------------------------------------------- separation from execution


def test_registration_and_observation_never_admit_queued_jobs(home, spawn, gate, tmp_path):
    st = Store(home)
    q = queued(st)
    other = tmp_path / "other-store"
    Store(str(other)).close()
    before_other = digest(other)
    p1, _ = spawn(gate.cmd("p1"))
    p2, _ = spawn(py("import time; time.sleep(30)"), log="2.log")
    gate.ready("p1")
    j1 = adopt(st, p1, project="o", name="a")  # API
    gate.release("p1")
    assert run_cli("adopt", str(p2), "-p", "o", "-n", "b", home=home).returncode == 0  # CLI
    assert st.attempts(q) == []
    ended(st, j1)  # the watcher saw it end: no admission tick
    time.sleep(1.5)
    assert st.attempts(q) == [] and st.refresh(q)["state"] == S.WAITING
    api.unobserve([st.resolve_ref("@o/b", "o")[0]], st)
    run_cli("observations", home=home, check=True)
    run_cli("blinded", home=home, check=True)
    time.sleep(1)
    assert st.attempts(q) == []
    assert digest(other) == before_other  # registration wrote only to its own store
    with pytest.raises(ValueError):
        api.rerun(j1, st)


def test_read_only_dashboard_refuses_registration_and_progress_writes(home, spawn, tmp_path):
    pid, _ = spawn(py("import time; time.sleep(30)"))
    st = Store(home)
    for argv in (["--read-only", "adopt", str(pid)], ["--progress-only", "adopt", str(pid)],
                 ["--read-only", "notify", "on"], ["--read-only", "notify", "ack", "x"]):
        r = run_cli(*argv, home=home)
        assert r.returncode == 2 and "read-only mode" in r.stderr, argv
    jid = adopt(st, pid, project="ro")
    prog = os.path.join(st.attempt_dir(jid, 1), "progress.jsonl")
    r = run_cli("--read-only", "progress", "3/10", "--job", str(jid), home=home)
    assert r.returncode == 2 and not os.path.exists(prog)
    r = run_cli("--read-only", "unobserve", str(jid), home=home)
    assert r.returncode == 2 and st.refresh(jid)["state"] == S.RUNNING
    env = dict(os.environ, NODUS_HOME=home, NODUS_READ_ONLY="1", PYTHONPATH=SRC)
    code = (f"import nodus\nfrom nodus.policy import ReadOnlyError\nwith nodus.JobManager(project='ro'):\n"
            f"    for f in (lambda: nodus.adopt({pid}), lambda: nodus.unobserve({jid}), lambda: nodus.acknowledge('x')):\n"
            f"        try:\n            f(); print('WROTE')\n        except ReadOnlyError:\n            print('refused')\n")
    r = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, env=env)
    assert r.stdout.split() == ["refused"] * 3, r.stderr
    from .test_tui import drive

    os.environ["NODUS_READ_ONLY"] = "1"
    try:
        async def steps(app, pilot):
            app.query_one("#jobs").move_cursor(row=app.row_keys.index(f"j:{jid}"))
            for k in ("k", "y", "r", "right_square_bracket", "d", "y"):
                await pilot.press(k)
                await pilot.pause(0.1)
            return True
        assert drive(st, steps, read_only=True)
    finally:
        del os.environ["NODUS_READ_ONLY"]
    assert not os.path.exists(prog) and st.refresh(jid)["state"] == S.RUNNING and proc.is_alive(pid, None)


# --------------------------------------------------------------------------- identity edge cases


def test_rapid_exit_during_registration(store, spawn, monkeypatch):
    from nodus import launch as L

    pid, _ = spawn(py("import time; time.sleep(30)"))
    real_inspect = A.inspect

    def inspect_then_exit(p):  # the process ends right after it was inspected
        info = real_inspect(p)
        proc.signal_verified(p, info["starttime"], signal.SIGKILL)
        wait_for(lambda: not proc.is_alive(p, info["starttime"]))
        return info
    monkeypatch.setattr(A, "inspect", inspect_then_exit)
    with pytest.raises(AdoptError, match="ended while it was being registered"):
        adopt(store, pid, project="rx")
    assert store.db.execute("SELECT COUNT(*) FROM jobs").fetchone()[0] == 0  # nothing recorded
    monkeypatch.setattr(A, "inspect", real_inspect)

    p2, _ = spawn(py("import time; time.sleep(30)"), log="2.log")
    real_launch = L.launch

    def exit_then_launch(st, jid, spec, observe=None, **kw):  # it ends between the check and the watcher
        proc.signal_verified(observe["pid"], observe["starttime"], signal.SIGKILL)
        wait_for(lambda: not proc.is_alive(observe["pid"], observe["starttime"]))
        return real_launch(st, jid, spec, observe=observe, **kw)
    monkeypatch.setattr(L, "launch", exit_then_launch)
    jid = adopt(store, p2, project="rx", name="late")
    st = ended(store, jid)
    assert st["state"] == S.UNKNOWN and "already gone when watching started" in st["evidence"][0]
    assert st.get("accounting") == "unavailable" and st.get("cpu_s") is None
    assert "cpu unavailable" in run_cli("show", str(jid), home=store.home, check=True).stdout


def test_zombies_permissions_and_duplicates(store, spawn, tmp_path, monkeypatch):
    (tmp_path / "z.py").write_text("import os, time\nif os.fork() == 0:\n    os._exit(0)\ntime.sleep(30)\n")
    parent = python_of(spawn(f"{sys.executable} z.py")[0])
    zombie = wait_for(lambda: next((p for p, _ in [(int(n), 0) for n in os.listdir("/proc") if n.isdigit()]
                                    if (proc.proc_stat(p) or (0,))[0] == parent
                                    and (proc.proc_stat(p) or "xxxxx")[4] == "Z"), None))
    with pytest.raises(AdoptError, match="no running process"):
        adopt(store, zombie, project="z")

    pid, _ = spawn(py("import time; time.sleep(30)"), log="p.log")
    real = os.listdir

    def denied(path):
        if path == f"/proc/{pid}/fd":
            raise PermissionError(13, "Permission denied")
        return real(path)
    monkeypatch.setattr(os, "listdir", denied)
    with pytest.raises(AdoptError, match="permission denied"):
        adopt(store, pid, project="z")
    monkeypatch.setattr(os, "listdir", real)

    jid = adopt(store, pid, project="z", external_id="R", external_attempt="1")
    with pytest.raises(AdoptError, match="already observed"):
        adopt(store, pid, project="z")
    with pytest.raises(AdoptError, match="still observing"):
        adopt(store, pid, project="z", external_id="R", external_attempt="2")
    api.unobserve([jid], store)
    p2, _ = spawn(py("import time; time.sleep(30)"), log="q.log")
    with pytest.raises(AdoptError, match="attempt '1' of job .* is already registered"):
        adopt(store, p2, project="z", external_id="R", external_attempt="1")
    assert store.attempts(jid) == [1]


# --------------------------------------------------------------------------- outcomes need the owner's evidence


def test_parent_exits_zero_while_its_child_fails(store, spawn, gate, tmp_path):
    # the child fails (exit 3); its owner (a wrapper) records that; the parent exits 0 before it
    (tmp_path / "child.sh").write_text(f"{sys.executable} {gate.script} {tmp_path}/$2; "
                                       f"{py('import sys; sys.exit(3)')} "
                                       "|| echo '{\"status\": \"failed\"}' > \"$1\"\n")
    gate.names.update({"c1", "c2"})
    pid, _ = spawn(f"sh child.sh plain.json c1 & {gate.cmd('pa1')}; exit 0")
    gate.ready("pa1")
    j_plain = adopt(store, pid, project="pc", name="parent-plain")
    gate.release("pa1")
    st = ended(store, j_plain)
    assert st["state"] == S.UNKNOWN and st["termination"] == "observation_ended"  # exit 0 is not success

    pid2, _ = spawn(f"sh child.sh rec.json c2 & {gate.cmd('pa2')}; exit 0", log="b.log")
    gate.ready("pa2")
    gate.ready("c2")
    kids = proc.descendants(pid2)
    j = adopt(store, pid2, project="pc", name="parent-with-record",
              completion=check_completion(str(tmp_path / "rec.json"), None))
    gate.release("pa2")  # the parent ends; the child waits until it is released below
    st = ended(store, j)
    assert st["state"] == S.UNKNOWN  # the parent is gone; its child still runs and no record exists yet
    assert kids and any(proc.is_alive(p, s) for p, s in kids)  # the child was not touched
    gate.release("c2")
    st = wait_for(lambda: (x := store.refresh(j))["state"] == S.FAILED and x, 20)  # the owner's record lands
    assert "status 'failed'" in " ".join(st["evidence"])


def test_capped_job_resumes_under_a_new_pid(store, spawn, gate, tmp_path):
    rec = check_completion(str(tmp_path / "rec.json"), "status=state,attempt_id=attempt")
    # waits for its gate (named in the environment, so the command line stays the same), then records
    (tmp_path / "w.py").write_text(f"import json, sys\nexec(open({str(gate.script)!r}).read())\n"
                                   "json.dump({'state': sys.argv[1], 'attempt': sys.argv[2]}, open('rec.json', 'w'))\n")
    p1, _ = spawn(f"{gate.env('w1')} {sys.executable} w.py capped a1")
    gate.ready("w1")
    jid = adopt(store, p1, project="cap", external_id="run-7", external_attempt="a1", completion=rec)
    gate.release("w1")
    st = ended(store, jid)
    assert st["state"] == S.UNKNOWN and st["termination"] == "checkpoint"

    same_cmd, _ = spawn(f"{gate.env('look')} {sys.executable} w.py capped a1", log="lookalike.log")  # same command, not a resume
    gate.ready("look")  # never released: it is only looked at
    assert store.attempts(jid) == [1]  # never inferred from the command line
    other = adopt(store, same_cmd, project="cap", name="lookalike")
    assert other != jid and store.attempts(jid) == [1]
    api.unobserve([other], store)

    p2, _ = spawn(f"{gate.env('w2')} {sys.executable} w.py completed a2", log="2.log")
    gate.ready("w2")
    assert adopt(store, p2, project="cap", external_id="run-7", external_attempt="a2") == jid
    gate.release("w2")
    st = ended(store, jid)
    assert st["state"] == S.SUCCEEDED and store.attempts(jid) == [1, 2]
    o = A.observation(store, jid)
    assert [a["external_attempt"] for a in o["attempts"]] == ["a1", "a2"] and o["external_id"] == "run-7"

    p3, _ = spawn(gate.cmd("w3"), log="3.log")  # ends without writing a record
    gate.ready("w3")
    adopt(store, p3, project="cap", external_id="run-7", external_attempt="a3")
    gate.release("w3")
    st = ended(store, jid)
    assert st["state"] == S.UNKNOWN and any("not 'a3'" in e for e in st["evidence"])  # a2's record is not a3's


# --------------------------------------------------------------------------- ancestry and accounting


def test_parent_and_child_observed_separately_are_not_double_counted(store, spawn, tmp_path):
    (tmp_path / "burn.py").write_text("import time\nt = time.time()\nwhile time.time() - t < 6:\n    pass\n")
    sh, _ = spawn(f"{sys.executable} burn.py; sleep 30")
    child = wait_for(lambda: next((p for p, _ in proc.descendants(sh)
                                   if b"burn.py" in open(f"/proc/{p}/cmdline", "rb").read()), None))
    jp = adopt(store, sh, project="acct", name="parent")
    time.sleep(2.5)  # the parent's watcher samples the child first...
    jc = adopt(store, child, project="acct", name="child")  # ...then the child gets its own observation
    time.sleep(5)
    op, oc = A.observation(store, jp), A.observation(store, jc)
    up, uc = op["attempts"][0]["usage"], oc["attempts"][0]["usage"]
    assert oc["attempts"][0]["parent"] == {"pid": sh, "observed_job": jp}  # ancestry, not a dependency
    assert op["dependencies"].startswith("none")
    assert any(k.startswith(f"{child}:") for k in up["excluded_observed"])
    assert uc["cpu_s"] >= 3.0 and up["cpu_s"] < 0.5, (up, uc)  # the child's CPU is counted once
    assert up["accounting"] == "partial" and uc["accounting"] == "partial"
    show = run_cli("show", str(jc), home=store.home, check=True).stdout
    assert f"parent pid {sh} (observed as job {jp})" in show and "partial" in show


# --------------------------------------------------------------------------- blinded view

CANARIES = ["CANARY_ARGV", "CANARY_ENV", "CANARY_PATH", "CANARY_EVIDENCE", "CANARY_MSG", "CANARY_STEP", "CANARY_LOG",
            "CANARY_NAME", "CANARY_TAG"]
OUTCOME_WORDS = ["succeeded", "failed", "completed", "checkpoint", "unknown", "cancel", "exit", "evidence", "error"]


def test_blinded_view_exposes_only_the_allowlist_and_changes_nothing(home, spawn, tmp_path):
    st = Store(home)
    work = tmp_path / "CANARY_PATH"
    work.mkdir()
    (work / "obs.py").write_text(
        "import json, os, sys, time\n"
        "print('CANARY_LOG output', flush=True)\n"
        "for i in range(1, 4):\n"
        "    json.dump({'done': i, 'total': 10, 'msg': 'CANARY_MSG', 'step': 'CANARY_STEP'}, open('p.tmp', 'w'))\n"
        "    os.replace('p.tmp', 'p.json')\n"
        "    time.sleep(0.2)\n"
        "time.sleep(60)\n")
    sh = subprocess.run(["sh", "-c", f"( CANARY_ENV=1 {sys.executable} obs.py CANARY_ARGV ) > CANARY_PATH.log 2>&1 "
                                     "</dev/null & echo $!"], cwd=work, capture_output=True, text=True,
                        start_new_session=True, check=True)
    obs_pid = python_of(int(sh.stdout))
    try:
        jo = adopt(st, obs_pid, project="blind", name="CANARY_NAME", tags=["CANARY_TAG"],
                   progress=check_progress(file=str(work / "p.json"), mapping="done=done,total=total,message=msg,step=step"),
                   completion=check_completion(str(work / "CANARY_EVIDENCE.json"), None))
        wait_for(lambda: os.path.exists(os.path.join(st.attempt_dir(jo, 1), "progress.jsonl")))
        events.configure(home, enabled=True)
        # a finished run job with canaries everywhere, and one whose outcome is recorded
        done = api.submit(["sh", "-c", "echo CANARY_LOG; nodus progress 1/2 -s CANARY_STEP -m CANARY_MSG; exit 3"],
                          store=st, project="blind", name="CANARY_NAME2", tags=["CANARY_TAG"], tier="detached",
                          cwd=str(work), env=dict(os.environ, CANARY_ENV="1", PATH=os.path.dirname(sys.executable)
                                                  + os.pathsep + os.environ["PATH"], PYTHONPATH=SRC))
        api.wait([done], st, timeout=30)
        no_tick_running(home)  # the ended job's own admission pass would start the queued one
        q = queued(st, project="blind")  # runnable, never admitted by the view
        st.refresh(done)  # an unacknowledged notification exists
        acks_before = sorted(n for n in os.listdir(os.path.join(home, "events")) if n.endswith(".ack"))
        wait_for(lambda: any(r["progress"] for r in blinded.view(home, "blind")))
        time.sleep(0.5)
        before = digest(home)

        audit = os.path.join(tmp_path, "opened.txt")
        code = ("import sys, json\nopened = []\n"
                "sys.addaudithook(lambda ev, a: opened.append(str(a[0])) if ev == 'open' else None)\n"
                "import nodus\nfrom nodus.cli import main\n"
                "rc1 = main(['blinded', '-p', 'blind', '--json'])\nrc2 = main(['blinded', '-p', 'blind'])\n"
                "print(json.dumps(nodus.blinded_view('blind')))\n"
                f"open({audit!r}, 'w').write('\\n'.join(opened))\n")
        r = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True,
                           env=dict(os.environ, NODUS_HOME=home, PYTHONPATH=SRC))
        assert r.returncode == 0, r.stderr
        out = r.stdout + r.stderr
        for c in CANARIES:
            assert c not in out, c
        low = out.lower()
        for w in OUTCOME_WORDS:
            assert w not in low, w
        rows = json.loads(r.stdout.strip().splitlines()[-1])
        assert len(rows) == 3
        assert all(set(x) == set(blinded.FIELDS) and x["id"].startswith("o-") for x in rows)
        assert {x["liveness"] for x in rows} == {"alive", "not alive", "not started"}
        live = next(x for x in rows if x["liveness"] == "alive")
        assert live["done"] == 3 and live["total"] == 10 and live["cpu_s"] is not None
        ended = next(x for x in rows if x["liveness"] == "not alive")  # usage recorded apart from the exit record
        assert ended["cpu_s"] is not None and ended["accounting"].startswith("rusage"), ended
        opened = [p for p in open(audit).read().splitlines() if p.startswith(home)]
        allowed = ("public.json", "shim.json", "usage.json", "progress.jsonl")
        assert opened and all(os.path.basename(p) in allowed for p in opened), \
            [p for p in opened if os.path.basename(p) not in allowed]
        assert digest(home) == before  # nothing written: no refresh, no progress, no events, no acks
        assert st.attempts(q) == []  # the queued runnable job was not launched
        assert sorted(n for n in os.listdir(os.path.join(home, "events")) if n.endswith(".ack")) == acks_before
    finally:
        for p, s in [(obs_pid, proc.starttime(obs_pid))]:
            proc.signal_verified(p, s, signal.SIGKILL)


@pytest.mark.parametrize("tier", TIERS)
def test_blinded_view_reports_cpu_of_ended_jobs_without_opening_exit_records(home, tier):
    st = Store(home)
    burn = "import time\nt = time.process_time()\nwhile time.process_time() - t < 1.5:\n    pass\n"
    jid = api.submit([sys.executable, "-c", burn], store=st, project="blind", tier=tier)
    assert api.wait([jid], st, timeout=60)[jid]["state"] == S.SUCCEEDED
    usage = json.load(open(os.path.join(st.attempt_dir(jid, 1), "usage.json")))
    assert set(usage) == {"cpu_s", "max_rss_kb", "accounting", "final"}  # numbers only, no outcome
    (row,) = blinded.view(home, "blind")
    assert row["liveness"] == "not alive" and row["cpu_s"] >= 1.4
    assert row["accounting"] == ("exact (cgroup)" if tier == "systemd" else "rusage (the job's reaped processes)")
    # a job that ended under 0.2.0a3 has no usage.json: still nothing from the exit record
    os.unlink(os.path.join(st.attempt_dir(jid, 1), "usage.json"))
    (row,) = blinded.view(home, "blind")
    assert row["cpu_s"] is None and row["accounting"].startswith("unavailable")


# --------------------------------------------------------------------------- local notifications


def test_notifications_are_opt_in_deduplicated_acknowledged_and_survive_restarts(home, spawn, gate, tmp_path):
    st = Store(home)
    p0, _ = spawn(gate.cmd("n0"), log="0.log")
    gate.ready("n0")
    j0 = adopt(st, p0, project="n", name="before")
    gate.release("n0")
    ended(st, j0)
    assert not os.path.exists(os.path.join(home, "events"))  # off by default: nothing recorded
    assert "local notifications on" in run_cli("notify", "on", home=home, check=True).stdout

    rec = check_completion(str(tmp_path / "done.json"), None)
    p1, _ = spawn(f"{gate.cmd('n1')}; echo '{{\"status\": \"completed\"}}' > done.json")
    p2, _ = spawn(gate.cmd("n2"), log="2.log")
    gate.ready("n1")
    gate.ready("n2")
    j1 = adopt(st, p1, project="n", name="confirmed", completion=rec)
    j2 = adopt(st, p2, project="n", name="vanished")
    gate.release("n1")
    gate.release("n2")
    run = api.submit(["true"], store=st, project="n", name="ran", tier="detached")
    api.wait([j1, j2, run], st, timeout=30)
    for _ in range(3):  # many refreshes, a new store handle ("restart"), a reindex: still one event per fact
        st2 = Store(home)
        for j in (j1, j2, run):
            st2.refresh(j)
        st2.reindex()
        st2.close()
    evs = events.list_events(home)
    kinds = sorted((e["job"], e["kind"]) for e in evs)
    assert kinds == sorted([(j1, "observation.ended"), (j1, "job.completed"), (j2, "observation.ended"),
                            (run, "job.succeeded")]), kinds
    assert len({e["id"] for e in evs}) == len(evs) == 4
    ids = {e["kind"] + str(e["job"]): e["id"] for e in evs}
    sid = json.load(open(os.path.join(home, "store.json")))["store_id"]
    assert ids[f"observation.ended{j1}"] == proc.event_id(f"{sid}:obs:{j1}:1:ended")  # durable, derived ids

    r = run_cli("notify", "ack", ids[f"observation.ended{j2}"][:8], home=home, check=True)
    assert "acknowledged" in r.stdout
    assert "already acknowledged" in run_cli("notify", "ack", ids[f"observation.ended{j2}"], home=home).stdout
    assert len(events.list_events(home)) == 3 and len(events.list_events(home, unacknowledged=False)) == 4
    assert run_cli("notify", "ack", "nosuchid", home=home).returncode == 1
    st3 = Store(home)
    st3.refresh(j2)
    assert len(events.list_events(home)) == 3  # an acknowledged event is not re-emitted after a restart
    text = run_cli("notify", home=home, check=True).stdout
    assert "job.completed" in text and "observation.ended" in text

    run_cli("notify", "on", "--blinded", "secret", home=home, check=True)
    p3, _ = spawn(gate.cmd("n3"), log="3.log")
    gate.ready("n3")
    j3 = adopt(st3, p3, project="secret", name="CANARY_NAME")
    gate.release("n3")
    ended(st3, j3)
    (e,) = [x for x in events.list_events(home) if x.get("project") == "secret"]
    assert e["kind"] == "activity.ended" and e["opaque"].startswith("o-") and "CANARY" not in json.dumps(e)
    assert "job" not in e and "ref" not in e and "key" not in e and "attempt" not in e
