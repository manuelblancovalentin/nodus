"""Regression tests for the re-review of cbba39f: progress writes obey read-only modes."""

import os

import pytest

import nodus
from nodus import api
from nodus import states as S
from nodus.policy import ReadOnlyError
from nodus.store import Store

from .conftest import nodus as run_cli


def _finished_job(home):
    with nodus.JobManager(home, project="rp", tier="detached"):
        j = nodus.submit(["sh", "-c", "echo 0.5 >> $NODUS_PROGRESS"], name="j")
        assert j.wait(timeout=20)["state"] == S.SUCCEEDED
    st = Store(home)
    return int(j), os.path.join(st.attempt_dir(int(j), 1), "progress.jsonl")


@pytest.mark.parametrize("mode", ["--read-only", "--progress-only"])
def test_cli_progress_is_refused_in_restricted_modes(home, mode):
    jid, path = _finished_job(home)
    before = open(path).read()
    r = run_cli(mode, "progress", "8/10", "--job", str(jid), home=home)
    assert r.returncode == 2 and "read-only mode" in r.stderr
    assert open(path).read() == before
    assert run_cli("progress", "8/10", "--job", str(jid), home=home).returncode == 0  # unrestricted: works
    assert open(path).read() != before


@pytest.mark.parametrize("var", ["NODUS_READ_ONLY", "NODUS_PROGRESS_ONLY"])
def test_python_helpers_are_refused_in_restricted_modes(home, monkeypatch, var):
    jid, path = _finished_job(home)
    monkeypatch.setenv("NODUS_PROGRESS", path)
    before = open(path).read()
    monkeypatch.setenv(var, "1")
    with pytest.raises(ReadOnlyError):
        nodus.progress(3, 10)
    with pytest.raises(ReadOnlyError):
        nodus.steps("a", "b")
    with pytest.raises(ReadOnlyError):
        list(nodus.track(range(3)))
    assert open(path).read() == before
    monkeypatch.delenv(var)
    assert nodus.progress(3, 10) is True and list(nodus.track(range(3))) == [0, 1, 2]
    assert open(path).read() != before
    api.archive([jid], Store(home))
