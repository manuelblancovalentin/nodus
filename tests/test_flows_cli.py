"""Flows from stdin, conditions end to end, the CLI surface, concurrency, reindex, purity."""

import json
import os
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor

import pytest

from nodus import api
from nodus import states as S
from nodus.store import Store
from nodus.jobspec import SubmitError, submit_flow

from .conftest import nodus

FLOW = """
name = "sweep"
max_parallel = 2
[defaults]
tags = ["t"]
[[task]]
name = "prep"
cmd = ["sh", "-c", "echo prep"]
[[task]]
name = "train"
cmd = "echo lr={lr} seed={seed} > out-{lr}-{seed}.txt; sleep 0.3"
matrix = { lr = [0.1, 0.01], seed = [1, 2] }
after = ["prep"]
[[task]]
name = "report"
cmd = "cat out-*.txt | wc -l"
when = "done(train) && !failed(prep)"
[[task]]
name = "cleanup"
cmd = "echo cleanup"
when = "failed(train) || failed(report)"
"""


def _flow_tasks(store, fid):
    return {store.spec(k)["key"]: store.refresh(k) for k in store.children(fid)}


def test_flow_from_stdin(home, tmp_path):
    os.chdir(tmp_path)
    r = nodus("submit", input=FLOW, home=home, check=True)
    fid = int(r.stdout.strip())
    w = nodus("wait", "-q", str(fid), home=home)
    assert w.returncode == 0, w.stderr
    st = Store(home)
    tasks = _flow_tasks(st, fid)
    assert len(tasks) == 7
    assert tasks["cleanup"]["state"] == S.SKIPPED
    assert all(t["state"] == S.SUCCEEDED for k, t in tasks.items() if k != "cleanup")
    rep = [k for k in st.children(fid) if st.spec(k)["key"] == "report"][0]
    log = open(os.path.join(st.attempt_dir(rep, 1), "output.log")).read()
    assert log.strip() == "4"
    assert st.spec(rep)["tags"] == ["t"]
    tree = nodus("tree", str(fid), home=home, check=True).stdout
    assert "train[lr=0.1,seed=1]" in tree and "skipped" in tree


def test_flow_max_parallel(store, tmp_path):
    flow = {"max_parallel": 2, "task": [
        {"name": "w", "cmd": ["sh", "-c", f"date +%s.%N >> {tmp_path}/starts; sleep 0.6; date +%s.%N >> {tmp_path}/ends"],
         "matrix": {"i": [1, 2, 3, 4, 5]}}]}
    fid = submit_flow(store, json.dumps(flow), tier="detached")
    api.wait([fid], store, timeout=60)
    starts = sorted(float(x) for x in open(tmp_path / "starts"))
    ends = sorted(float(x) for x in open(tmp_path / "ends"))
    events = sorted([(t, 1) for t in starts] + [(t, -1) for t in ends])
    running = peak = 0
    for _, d in events:
        running += d
        peak = max(peak, running)
    assert peak <= 2
    assert len(starts) == 5


def test_flow_failure_propagates(store):
    flow = {"task": [
        {"name": "a", "cmd": ["false"]},
        {"name": "b", "cmd": ["true"], "after": ["a"]},
        {"name": "c", "cmd": ["true"], "after": ["b"]},
        {"name": "on_fail", "cmd": ["true"], "after_fail": ["a"]},
    ]}
    fid = submit_flow(store, json.dumps(flow), tier="detached")
    res = api.wait([fid], store, timeout=30)[fid]
    tasks = _flow_tasks(store, fid)
    assert tasks["b"]["state"] == S.DEPENDENCY_FAILED
    assert tasks["c"]["state"] == S.DEPENDENCY_FAILED
    assert tasks["on_fail"]["state"] == S.SUCCEEDED
    assert res["state"] == S.FAILED and api.exit_code_for(res) == 1


@pytest.mark.parametrize("text,msg", [
    ('[[task]]\nname="a"\ncmd="x"\nafter=["b"]\n[[task]]\nname="b"\ncmd="y"\nafter=["a"]', "cycle"),
    ('[[task]]\nname="a"\ncmd="x"\nafter=["nope"]', "neither a task of this flow"),
    ('[[task]]\nname="a"\ncmd="x"\n[[task]]\nname="a"\ncmd="y"', "duplicate"),
    ('[[task]]\nname="a"\ncmd="x"\nwhen="ok(a)"', "itself"),
    ('[[task]]\nname="a"', "no cmd"),
    ('[[task]]\nname="a"\ncmd="x"\nbogus=1', "unknown field"),
    ('name="x"', "at least one"),
    ('{"task": [}', "invalid JSON"),
])
def test_flow_validation(store, text, msg):
    with pytest.raises(SubmitError, match=msg):
        submit_flow(store, text)
    assert store.db.execute("SELECT COUNT(*) FROM jobs").fetchone()[0] == 0  # nothing half-created


def test_cli_conditions_and_exit_codes(home):
    a = int(nodus("submit", "--", "sleep", "0.5", home=home, check=True).stdout)
    b = int(nodus("submit", "--", "false", home=home, check=True).stdout)
    c = int(nodus("submit", "--when", f"ok({a}) || ok({b})", "--", "echo", "C", home=home, check=True).stdout)
    d = int(nodus("submit", "--after", str(a), "--after", str(b), "--", "echo", "D", home=home, check=True).stdout)
    e = int(nodus("submit", "--when", f"ok({a}) ^ ok({b})", "--", "true", home=home, check=True).stdout)
    assert nodus("wait", "-q", str(c), home=home).returncode == 0
    assert nodus("wait", "-q", str(d), home=home).returncode == 123
    assert nodus("wait", "-q", str(e), home=home).returncode == 0
    show = nodus("show", str(d), home=home, check=True).stdout
    assert "dependency_failed" in show and "✗" in show
    assert nodus("logs", str(c), home=home, check=True).stdout == "C\n"


def test_cli_rejects_unknown_dependency(home):
    r = nodus("submit", "--after", "999", "--", "true", home=home)
    assert r.returncode == 2 and "no such job: 999" in r.stderr
    r = nodus("submit", "--when", "ok(1) &&", "--", "true", home=home)
    assert r.returncode == 2 and "condition" in r.stderr


def test_cli_shell_guard_and_run(home):
    r = nodus("submit", "echo hi && echo there", home=home)
    assert r.returncode == 2 and "--shell" in r.stderr
    r = nodus("run", "-q", "--shell", "--", "exit 5", home=home)
    assert r.returncode == 5


def test_cli_ls_stats_json(home):
    nodus("run", "-q", "-p", "alpha", "-t", "x", "--", "true", home=home, check=True)
    nodus("run", "-q", "-p", "beta", "--", "true", home=home, check=True)
    rows = json.loads(nodus("ls", "--json", home=home, check=True).stdout)
    assert {r["project"] for r in rows} == {"alpha", "beta"}
    stats = json.loads(nodus("stats", "--json", home=home, check=True).stdout)
    assert {s["key"]: s["jobs"] for s in stats} == {"alpha": 1, "beta": 1}
    tags = json.loads(nodus("stats", "--by", "tag", "--json", home=home, check=True).stdout)
    assert tags[0]["key"] == "x"


def test_doctor_runs(home):
    r = nodus("doctor", "--json", home=home, check=True)
    f = json.loads(r.stdout)
    assert f["tier"] in ("systemd", "detached")


def test_concurrent_submits_unique_ids(home):
    """T1.2-lite: 4 concurrent submitters x 15 jobs -> 60 distinct ids, none lost."""
    def worker(_):
        return [int(nodus("submit", "--tier", "detached", "--", "true", home=home, check=True).stdout)
                for _ in range(15)]

    with ThreadPoolExecutor(4) as ex:
        ids = [i for chunk in ex.map(worker, range(4)) for i in chunk]
    assert len(ids) == 60 and len(set(ids)) == 60
    st = Store(home)
    api.wait(ids, st, timeout=120)
    assert st.db.execute("SELECT COUNT(*) FROM jobs WHERE state='succeeded'").fetchone()[0] == 60


def test_reindex_reproduces_ls(home):
    nodus("run", "-q", "--", "true", home=home, check=True)
    nodus("run", "-q", "--", "false", home=home)
    fid = int(nodus("submit", input='[[task]]\nname="a"\ncmd=["false"]\n[[task]]\nname="b"\ncmd=["true"]\nafter=["a"]',
                    home=home, check=True).stdout)
    nodus("wait", "-q", str(fid), home=home)
    before = json.loads(nodus("ls", "-a", "--json", home=home, check=True).stdout)
    os.unlink(os.path.join(home, "index.sqlite"))
    nodus("reindex", home=home, check=True)
    after = json.loads(nodus("ls", "-a", "--json", home=home, check=True).stdout)
    assert before == after


def test_import_purity():
    """T1.4: importing nodus touches no RNG, logging, signal handler or stdout."""
    code = (
        "import random, logging, signal, sys, io\n"
        "random.seed(1); s = random.getstate()\n"
        "h = signal.getsignal(signal.SIGTERM); lv = logging.getLogger().handlers[:]\n"
        "buf = io.StringIO(); old = sys.stdout; sys.stdout = buf\n"
        "import nodus; nodus.__version__\n"
        "sys.stdout = old\n"
        "assert random.getstate() == s and signal.getsignal(signal.SIGTERM) == h\n"
        "assert logging.getLogger().handlers == lv and buf.getvalue() == ''\n"
        "assert 'sqlite3' not in sys.modules and 'subprocess' not in sys.modules\n"
        "print('pure')\n"
    )
    r = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert r.stdout.strip() == "pure", r.stderr


def test_started_condition(store):
    a = api.submit(["sleep", "1"], store=store, tier="detached")
    b = api.submit(["true"], store=store, tier="detached", when=f"started({a})")
    st = api.wait([b], store, timeout=10)[b]
    assert st["state"] == S.SUCCEEDED
    assert store.refresh(a)["state"] in S.ACTIVE  # b ran while a was still running


def test_after_time_condition(store):
    when = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(time.time() + 2))
    a = api.submit(["true"], store=store, tier="detached", when=f'after("{when}")')
    assert store.refresh(a)["state"] == S.WAITING
    st = api.wait([a], store, timeout=15)[a]  # the scheduled tick (or wait's own) launches it
    assert st["state"] == S.SUCCEEDED and st["started"] >= time.time() - 15


def test_cancel_flow_cancels_waiting_and_running(store):
    flow = {"task": [{"name": "long", "cmd": ["sleep", "60"]},
                     {"name": "after", "cmd": ["true"], "after": ["long"]}]}
    fid = submit_flow(store, json.dumps(flow), tier="detached")
    time.sleep(0.5)
    api.cancel([fid], store)
    res = api.wait([fid], store, timeout=30)[fid]
    assert res["state"] == S.CANCELLED
    tasks = _flow_tasks(store, fid)
    assert tasks["long"]["state"] == S.CANCELLED and tasks["after"]["state"] == S.CANCELLED


def test_python_api_names_stay_callable(home):
    import nodus

    a = nodus.submit(["true"], tier="detached")
    b = nodus.submit("echo two", when=f"ok({a})", tier="detached")  # 2nd call: must not be shadowed
    assert nodus.wait([b])[b]["state"] == S.SUCCEEDED
    assert callable(nodus.submit) and callable(nodus.wait)
