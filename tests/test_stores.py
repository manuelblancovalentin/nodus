"""`nodus stores`: the stores used from the command line, with job and project counts."""

import json
import os

from nodus import stores as R

from .conftest import nodus as cli


def test_stores_lists_what_was_used_with_counts(home, tmp_path):
    other = str(tmp_path / "other")
    cli("submit", "--wait", "-p", "alpha", "--", "true", home=home, check=True)
    cli("submit", "--wait", "-p", "beta", "--", "false", home=home)
    cli("ls", home=other, check=True)
    rows = json.loads(cli("stores", "--json", home=home, check=True).stdout)
    by = {r["path"]: r for r in rows}
    assert set(by) == {os.path.abspath(home), other}
    assert by[os.path.abspath(home)]["current"] and not by[other]["current"]
    assert by[os.path.abspath(home)]["projects"]["alpha"]["jobs"] == 1
    assert by[os.path.abspath(home)]["states"] == {"succeeded": 1, "failed": 1}
    text = cli("stores", "--projects", home=home, check=True).stdout
    assert text.startswith(f"* {os.path.abspath(home)}  2 jobs") and "beta" in text
    assert "registry" not in os.listdir(home)  # nothing written into the store itself


def test_the_list_lives_outside_stores_and_can_forget(home, tmp_path):
    cli("ls", home=home, check=True)
    assert R.registry_path() == str(tmp_path / "nodus-stores.json")
    assert os.stat(R.registry_path()).st_mode & 0o077 == 0
    r = cli("stores", "--forget", home, home=home, check=True)
    assert "untouched" in r.stdout and os.path.isdir(home)
    assert cli("stores", "--forget", "/nowhere", home=home).returncode != 0


def test_read_only_does_not_record(home, monkeypatch):
    monkeypatch.setenv("NODUS_READ_ONLY", "1")
    cli("ls", home=home)
    assert not os.path.exists(R.registry_path())


def test_a_gone_store_is_shown_as_gone(home, tmp_path):
    R.touch(str(tmp_path / "vanished"))
    assert "(gone)" in cli("stores", home=home, check=True).stdout
