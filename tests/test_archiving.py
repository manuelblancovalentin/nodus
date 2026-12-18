"""Automatic archiving of finished jobs by age (archive --auto)."""

import json
import time

import pytest

from nodus import archiving as AR
from nodus import states as S
from nodus.jobspec import submit_command

from .conftest import nodus as cli, wait_for


def finished(store, cmd, ended_ago):
    j = submit_command(store, cmd, tier="detached", project="ar")
    assert wait_for(lambda: store.refresh(j)["state"] in S.TERMINAL, 20)
    store.db.execute("UPDATE jobs SET ended=? WHERE id=?", (time.time() - ended_ago, j))
    store.db.commit()
    return j


def archived(store, j):
    return bool(store.db.execute("SELECT archived FROM jobs WHERE id=?", (j,)).fetchone()[0])


def test_default_policy_archives_old_successes_sooner_than_failures(store):
    old_ok = finished(store, ["true"], 4 * 86400)
    new_ok = finished(store, ["true"], 3600)
    old_fail = finished(store, ["false"], 4 * 86400)
    older_fail = finished(store, ["false"], 15 * 86400)
    done = AR.apply(store, force=True)
    assert sorted(done) == sorted([old_ok, older_fail])
    assert archived(store, old_ok) and archived(store, older_fail)
    assert not archived(store, new_ok) and not archived(store, old_fail)
    ev = [e for e in store.events(old_ok) if e["type"] == "archived"][0]
    assert ev["auto"] is True
    assert str(old_ok) in cli("ls", "--archived", "--json", home=store.home, check=True).stdout


def test_applied_at_most_hourly_and_never_running_jobs(store):
    j = submit_command(store, ["sleep", "60"], tier="detached", project="ar")
    assert AR.apply(store, force=True) == []
    old = finished(store, ["true"], 10 * 86400)
    assert AR.apply(store) == []  # ran a moment ago
    assert AR.apply(store, now=time.time() + AR.EVERY + 1) == [old]
    from nodus import api
    api.cancel([j], store)


def test_policy_can_be_changed_or_turned_off(store):
    old = finished(store, ["true"], 2 * 3600)
    r = cli("archive", "--auto", "succeeded=1h", "--now", "--json", home=store.home, check=True)
    out = json.loads(r.stdout)
    assert out["after"]["succeeded"] == 3600 and out["after"]["failed"] == 14 * 86400 and out["archived"] == [old]
    cli("archive", "--auto", "off", home=store.home, check=True)
    assert "off" in cli("archive", "--auto", home=store.home, check=True).stdout
    older = finished(store, ["true"], 30 * 86400)
    assert AR.apply(store, force=True) == [] and not archived(store, older)
    from nodus.util import read_jsonl
    assert [e["type"] for e in read_jsonl(f"{store.home}/events.jsonl")].count("archive_policy") == 2


@pytest.mark.parametrize("text", ["succeeded", "bogus=1d", "failed=soon"])
def test_bad_policies_are_refused(store, text):
    r = cli("archive", "--auto", text, home=store.home)
    assert r.returncode != 0 and r.stderr


def test_read_only_never_archives(store, monkeypatch):
    finished(store, ["true"], 10 * 86400)
    monkeypatch.setenv("NODUS_READ_ONLY", "1")
    assert AR.apply(store, force=True) == []
