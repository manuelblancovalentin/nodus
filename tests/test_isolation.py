"""The `nodus` command runs isolated from the caller's Python environment; its jobs do not.

A conflicting `nodus` and `textual` earlier on PYTHONPATH (a checkout, a scientific environment)
must not replace nodus' own code, whichever tool wrote the launcher. The job, though, must still
get the caller's whole environment, PYTHONPATH and an activated venv's `python` included.
"""

import json
import os
import subprocess
import sys
import textwrap

import pytest

import nodus

from .conftest import nodus as run_cli
from .conftest import wait_for

SRC = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")

# what a console-script launcher does, with no interpreter flag (as pip writes it)
LAUNCHER = "import sys, _nodus_entry; sys.argv[0] = 'nodus'; sys.exit(_nodus_entry.main())"


def installed() -> bool:
    """The isolated child finds nodus only through site-packages (an install, editable or not)."""
    r = subprocess.run([sys.executable, "-I", "-c", "import nodus, _nodus_entry"], capture_output=True)
    return r.returncode == 0


needs_install = pytest.mark.skipif(not installed(), reason="nodus is not installed in this interpreter "
                                   "(only on PYTHONPATH), so an isolated interpreter cannot find it")


@pytest.fixture
def shadow(tmp_path):
    """A directory with a fake `nodus` and a broken `textual`, as a stray PYTHONPATH entry would hold."""
    d = tmp_path / "shadow"
    (d / "nodus").mkdir(parents=True)
    (d / "nodus" / "__init__.py").write_text("__version__ = '9.9.9-shadow'\n")
    (d / "nodus" / "cli.py").write_text("def main(argv=None):\n    print('HIJACKED')\n    return 9\n")
    (d / "textual").mkdir()
    (d / "textual" / "__init__.py").write_text("raise ImportError('HIJACKED textual')\n")
    return str(d)


def launch(*args, env):
    return subprocess.run([sys.executable, "-c", LAUNCHER, *args], capture_output=True, text=True, env=env,
                          timeout=120)


def test_without_isolation_the_shadow_wins(shadow):
    """The problem itself: an unflagged launcher imports whatever PYTHONPATH offers first."""
    env = dict(os.environ, PYTHONPATH=shadow)
    r = subprocess.run([sys.executable, "-c", "import sys; from nodus.cli import main; sys.exit(main(['--version']))"],
                       capture_output=True, text=True, env=env)
    assert r.returncode == 9 and "HIJACKED" in r.stdout


@needs_install
def test_command_ignores_a_conflicting_nodus_and_textual_on_pythonpath(shadow, tmp_path):
    env = dict(os.environ, PYTHONPATH=shadow + os.pathsep + SRC, NODUS_HOME=str(tmp_path / "store"))
    r = launch("--version", env=env)
    assert r.returncode == 0 and r.stdout.strip() == f"nodus {nodus.__version__}", r.stdout + r.stderr
    r = launch("paths", "--json", env=env)
    p = json.loads(r.stdout)
    assert not p["package"].startswith(shadow) and p["python"] == sys.executable
    code = "import sys; print(sys.flags.isolated); import textual; print(textual.__file__)"
    r = subprocess.run([sys.executable, "-c", "import sys,_nodus_entry; _nodus_entry._RUN = sys.argv[1]; _nodus_entry.main()",
                        code], capture_output=True, text=True, env=env)
    isolated, textual_file = r.stdout.split()
    assert isolated == "1" and not textual_file.startswith(shadow)  # the panel's dependency is nodus' own


@needs_install
def test_jobs_keep_the_callers_environment(shadow, tmp_path):
    """Isolation is for nodus only: the job sees PYTHONPATH, variables and the activated venv."""
    venv = tmp_path / "science"
    subprocess.run([sys.executable, "-m", "venv", "--without-pip", str(venv)], check=True)
    home = str(tmp_path / "store")
    env = dict(os.environ, PYTHONPATH=shadow, NODUS_HOME=home, SCIENCE_VAR="kept", VIRTUAL_ENV=str(venv),
               PATH=str(venv / "bin") + os.pathsep + os.environ["PATH"])
    env["PYTHONPATH"] = shadow + os.pathsep + SRC  # the launcher module itself comes from the checkout
    job = textwrap.dedent("""
        import os, sys
        print(sys.prefix)
        print(os.environ.get("SCIENCE_VAR"))
        import nodus
        print(nodus.__version__)
    """)
    r = launch("submit", "-p", "iso", "--tier", "detached", "--", "python", "-c", job, env=env)
    assert r.returncode == 0, r.stdout + r.stderr
    jid = int(r.stdout.split()[0])
    assert wait_for(lambda: '"succeeded"' in run_cli("show", str(jid), "--json", home=home).stdout, 30)
    out = run_cli("logs", str(jid), home=home).stdout.split()
    # the job ran the activated venv's python, kept the variable, and imports whatever its own
    # PYTHONPATH says (here the shadow): nodus never edited the job's environment
    assert out == [str(venv), "kept", "9.9.9-shadow"], out


def test_already_isolated_runs_in_place(tmp_path):
    """Under -I there is nothing to do: no second exec."""
    env = dict(os.environ, NODUS_HOME=str(tmp_path / "store"), PYTHONPATH=SRC)
    code = ("import os, sys; sys.path.insert(0, sys.argv[1]); import _nodus_entry; "
            "_nodus_entry._RUN = 'unused'; os.execv = lambda *a: sys.exit('re-executed'); "
            "sys.argv = ['nodus', '--version']; sys.exit(_nodus_entry.main())")
    r = subprocess.run([sys.executable, "-I", "-c", code, SRC], capture_output=True, text=True, env=env)
    assert r.returncode == 0 and r.stdout.strip() == f"nodus {nodus.__version__}", r.stdout + r.stderr


def test_paths_lists_the_shared_files(tmp_path):
    home = tmp_path / "store"
    r = run_cli("paths", "--json", home=str(home))
    p = json.loads(r.stdout)
    for key, tail in (("man", "nodus.1"), ("tldr", "nodus.md")):
        assert p[key] and p[key].endswith(tail) and os.path.isfile(p[key]), (key, p[key])
    assert p["skill_names"] == ["nodus-diagnose", "nodus-flows", "nodus-jobs", "nodus-observe", "nodus-python",
                              "nodus-scheduling"]
    assert all(os.path.isfile(os.path.join(p["skills"], s, "SKILL.md")) for s in p["skill_names"])
    assert run_cli("paths", "man", home=str(home)).stdout.strip() == p["man"]
    assert p["store"] == str(home) and not home.exists()  # it reports the store, never creates it


# --------------------------------------------------------------------------- the progress fast path

FAST_CASES = [["0.42"], ["42%"], ["3/10"], ["5/20", "--step", "train", "-m", "epoch 5"], ["7/9", "-s", "eval"],
              ["1", "--message", "done"]]


@needs_install
@pytest.mark.parametrize("args", FAST_CASES)
def test_progress_fast_path_writes_what_the_full_cli_writes(tmp_path, shadow, args):
    fast, full = tmp_path / "fast.jsonl", tmp_path / "full.jsonl"
    env = dict(os.environ, PYTHONPATH=shadow)  # the fast path imports nothing that could be replaced
    assert launch("progress", *args, env=dict(env, NODUS_PROGRESS=str(fast))).returncode == 0
    r = subprocess.run([sys.executable, "-m", "nodus.cli", "progress", *args], capture_output=True, text=True,
                       env=dict(os.environ, NODUS_PROGRESS=str(full), PYTHONPATH=SRC))
    assert r.returncode == 0, r.stderr
    a, b = json.loads(fast.read_text()), json.loads(full.read_text())
    assert abs(a.pop("t") - b.pop("t")) < 30 and a == b
    assert list(a) == list(b)  # same key order: the same bytes apart from the time


@needs_install
@pytest.mark.parametrize("args,env_extra,expect", [
    (["--steps", "prep", "train"], {}, 0),        # not the simple form: the full CLI does it
    (["train 3/10"], {}, 2),                      # the full CLI's message (steps go in --step)
    (["bogus"], {}, 2),                           # the full CLI's message for a bad value
    (["3/10"], {"NODUS_READ_ONLY": "1"}, 2),      # read-only refuses, as before
    (["3/10"], {"NODUS_PROGRESS_ONLY": "yes"}, 2),
    (["3/10", "-s", "a", "-s", "b"], {}, 0),      # repeated option: argparse's rule (the last wins)
])
def test_progress_fast_path_hands_everything_else_to_the_cli(tmp_path, args, env_extra, expect):
    p = tmp_path / "p.jsonl"
    r = launch("progress", *args, env=dict(os.environ, NODUS_PROGRESS=str(p), **env_extra))
    assert r.returncode == expect, (r.stdout, r.stderr)
    if expect:
        assert not p.exists() or not p.read_text()
        assert r.stderr  # the CLI explained why


@needs_install
def test_progress_outside_a_job_still_explains(tmp_path):
    env = {k: v for k, v in os.environ.items() if k != "NODUS_PROGRESS"}
    r = launch("progress", "3/10", env=env)
    assert r.returncode != 0 and "not inside a nodus job" in r.stderr
