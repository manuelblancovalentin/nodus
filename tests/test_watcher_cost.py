"""A watcher's cost follows the observed tree, not the machine.

0.2.0a3's watcher read /proc/PID/stat for every process on the machine every 2 s: on a shared
server with thousands of processes that is most of its CPU (Kona measured about 4% of a core for
one observation). It now follows /proc/PID/task/TID/children from the observed process. These
tests use synthetic process trees the test starts, and a watcher object run in this process.
"""

import json
import os
import signal
import subprocess
import sys

import pytest

from nodus import _shim as S

from .conftest import wait_for

CHAIN = 'd=$1\nif [ "$d" -gt 0 ]; then sh "$0" $((d - 1)) & sh "$0" 0 & wait; else exec sleep 120; fi\n'


@pytest.fixture
def tree(tmp_path):
    """A synthetic tree: a chain of shells, each with an extra leaf, ending in sleeps."""
    (tmp_path / "chain.sh").write_text(CHAIN)
    p = subprocess.Popen(["sh", str(tmp_path / "chain.sh"), "4"], cwd=tmp_path, start_new_session=True,
                         stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    wait_for(lambda: len(S.descendants(p.pid)) >= 8, 30)
    yield p
    for d, st in S.descendants(p.pid):
        S.signal_verified(d, st, signal.SIGKILL)
    p.kill()
    p.wait()


def _watcher(tmp_path, pid):
    adir = tmp_path / "store" / "jobs" / "1" / "attempts" / "1"
    adir.mkdir(parents=True)
    return S.Watcher(str(adir), {"adopt": {"pid": pid, "starttime": S.starttime(pid)}})


def test_children_files_exist_here():
    assert S.children(os.getpid()) is not None, "this kernel lacks CONFIG_PROC_CHILDREN: the walk is never used"


def test_tree_walk_finds_what_the_full_scan_finds_and_excludes_the_same(tmp_path, tree):
    w = _watcher(tmp_path, tree.pid)
    # another observation owns one branch: its subtree must be left out by both methods
    branch = next(c for c in S.children(tree.pid) if S.children(c))
    (tmp_path / "store" / "observed.json").write_text(json.dumps({f"{branch}:{S.starttime(branch)}": 1.0}))
    assert w._walk
    walked, ex_walk = sorted(w._tree()), set(w.excluded)
    w._walk, w.excluded = False, set()
    scanned, ex_scan = sorted(w._tree()), set(w.excluded)
    assert walked == scanned and ex_walk == ex_scan == {f"{branch}:{S.starttime(branch)}"}
    assert (branch, S.starttime(branch)) not in walked and (tree.pid, S.starttime(tree.pid)) in walked


def test_a_sample_opens_nothing_outside_the_observed_tree(tmp_path, tree):
    w = _watcher(tmp_path, tree.pid)
    mine = {str(p) for p, _ in [(tree.pid, 0)] + S.descendants(tree.pid)}
    code = (
        "import json, sys\nsys.path[:0] = json.loads(sys.argv[1])\nfrom nodus import _shim as S\n"
        "opened = []\nsys.addaudithook(lambda ev, a: opened.append(str(a[0])) if ev == 'open' else None)\n"
        "w = S.Watcher(sys.argv[2], {'adopt': {'pid': int(sys.argv[3]), 'starttime': S.starttime(int(sys.argv[3]))}})\n"
        "w._sample(force=True)\n"
        "print(json.dumps([[p for p in opened if p.startswith('/proc/')], __import__('os').getpid()]))\n")
    r = subprocess.run([sys.executable, "-c", code, json.dumps(sys.path), w.adir, str(tree.pid)],
                       capture_output=True, text=True, check=True)
    opened, me = json.loads(r.stdout)
    pids = {p.split("/")[2] for p in opened}
    # the tree, the watcher itself (it checks once that children files exist), /proc/sys
    assert opened and pids <= mine | {str(me), "sys"}, sorted(pids - mine)  # 0.2.0a3 opened every process's stat


def test_falls_back_to_the_full_scan_without_children_files(tmp_path, tree, monkeypatch):
    w = _watcher(tmp_path, tree.pid)
    expected = sorted(w._tree())
    monkeypatch.setattr(S, "children", lambda pid: None)
    assert sorted(w._tree()) == expected and w._walk is False


def test_snapshots_are_not_flushed_but_the_final_record_is(tmp_path, tree, monkeypatch):
    w = _watcher(tmp_path, tree.pid)
    calls = []
    real = os.fsync
    monkeypatch.setattr(os, "fsync", lambda fd: (calls.append(fd), real(fd)))
    w._sample(force=True)
    assert calls == [] and json.load(open(os.path.join(w.adir, "usage.json")))["final"] is False
    w._write_usage(final=True)
    assert len(calls) == 2  # the file and its directory
