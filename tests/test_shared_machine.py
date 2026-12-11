"""A store on a shared machine: nothing another user creates can take over a user's index."""

import os
import stat

import pytest

from nodus import store as ST
from nodus.store import Store, UnsafeDirectoryError


@pytest.fixture
def on_nfs(tmp_path, monkeypatch):
    """Pretend the store is on a network filesystem, with the shared index base in tmp_path."""
    base = tmp_path / "var-tmp"
    base.mkdir()
    base.chmod(0o1777)  # like /var/tmp
    monkeypatch.setattr(ST, "INDEX_BASE", str(base))
    monkeypatch.setattr(ST, "is_network_fs", lambda path: True)
    monkeypatch.delenv("NODUS_INDEX_DIR", raising=False)
    return base


def test_a_new_store_and_its_shared_index_dir_are_private(tmp_path, on_nfs):
    st = Store(str(tmp_path / "home" / "store"))
    mine = on_nfs / f"nodus-{os.getuid()}"
    assert st.index_dir == str(mine / st.store_id)
    for d in (st.home, str(mine), st.index_dir):
        assert stat.S_IMODE(os.lstat(d).st_mode) & 0o077 == 0, d
    st.reindex()
    st.close()


def test_an_existing_store_keeps_its_permissions(tmp_path, monkeypatch):
    monkeypatch.delenv("NODUS_INDEX_DIR", raising=False)
    home = tmp_path / "store"
    home.mkdir(mode=0o755)
    home.chmod(0o755)
    Store(str(home)).close()
    assert stat.S_IMODE(home.stat().st_mode) == 0o755


@pytest.mark.parametrize("planted", ["writable", "symlink", "file"])
def test_a_planted_index_dir_is_refused(tmp_path, on_nfs, planted):
    mine = on_nfs / f"nodus-{os.getuid()}"
    if planted == "writable":  # what another user's mkdir + chmod 777 looks like from here
        mine.mkdir()
        mine.chmod(0o777)
    elif planted == "symlink":
        (tmp_path / "elsewhere").mkdir(mode=0o700)
        mine.symlink_to(tmp_path / "elsewhere")
    else:
        mine.write_text("")
    with pytest.raises(UnsafeDirectoryError, match="another user could control it"):
        Store(str(tmp_path / "store"))
    assert not (tmp_path / "elsewhere").exists() or not os.listdir(tmp_path / "elsewhere")  # nothing written there


def test_the_cli_explains_the_refusal(tmp_path, on_nfs, capsys):
    from nodus import cli

    mine = on_nfs / f"nodus-{os.getuid()}"
    mine.mkdir()
    mine.chmod(0o777)
    assert cli.main(["--home", str(tmp_path / "store"), "ls"]) != 0
    err = capsys.readouterr().err
    assert "another user could control it" in err and "NODUS_INDEX_DIR" in err and "Traceback" not in err
