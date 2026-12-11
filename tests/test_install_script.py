"""tools/install_system_wide.sh: refusals that need neither root nor the network."""

import os
import subprocess

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SCRIPT = os.path.join(ROOT, "tools", "install_system_wide.sh")


def run(*args, tmp):
    env = dict(os.environ, NODUS_INSTALL_TEST="1", NODUS_PREFIX=str(tmp / "opt"),
               NODUS_BINDIR=str(tmp / "bin"), NODUS_MANDIR=str(tmp / "man"))
    return subprocess.run(["bash", SCRIPT, *args], env=env, capture_output=True, text=True)


def test_syntax():
    assert subprocess.run(["bash", "-n", SCRIPT]).returncode == 0


def test_refuses_bad_input_and_never_replaces_unrelated_files(tmp_path):
    sha = "0" * 64
    assert "not an exact version" in run("install", "0.2", "/usr/bin/python3", sha, tmp=tmp_path).stderr
    assert "not a SHA-256" in run("install", "0.2.0a2", "/usr/bin/python3", "abc", tmp=tmp_path).stderr
    assert "no interpreter" in run("install", "0.2.0a2", "/nonexistent/python", sha, tmp=tmp_path).stderr
    (tmp_path / "opt" / "0.2.0a2").mkdir(parents=True)
    r = run("install", "0.2.0a2", "/usr/bin/python3", sha, tmp=tmp_path)
    assert "is never modified" in r.stderr and r.returncode == 1
    assert "not an installed version" in run("activate", "9.9.9", tmp=tmp_path).stderr
    v = tmp_path / "opt" / "0.2.0a2" / "bin"
    v.mkdir()
    (v / "nodus").write_text("#!/bin/sh\n")
    (v / "nodus").chmod(0o755)
    (tmp_path / "bin").mkdir()
    (tmp_path / "bin" / "nodus").write_text("someone else's nodus\n")
    r = run("activate", "0.2.0a2", tmp=tmp_path)
    assert "refusing to replace it" in r.stderr
    assert (tmp_path / "bin" / "nodus").read_text() == "someone else's nodus\n"
