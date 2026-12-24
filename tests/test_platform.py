"""Platform guard, store compatibility, version consistency and doctor's installation facts."""

import json
import os
import re
import subprocess
import sys

import pytest

import nodus
from nodus import api
from nodus.store import SCHEMA, Store

from .conftest import nodus as run_cli

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SRC = os.path.join(ROOT, "src")


def as_platform(platform: str, code: str, home: str) -> subprocess.CompletedProcess:
    """Run *code* in a fresh interpreter that believes it is on *platform*."""
    prog = f"import sys; sys.platform = {platform!r}\n" + code
    env = dict(os.environ, NODUS_HOME=home, PYTHONPATH=SRC)
    return subprocess.run([sys.executable, "-c", prog], capture_output=True, text=True, env=env, timeout=60)


@pytest.mark.parametrize("platform", ["darwin", "freebsd14", "aix"])  # win32 cannot be faked (stdlib imports _winapi)
def test_unsupported_platform_refuses_before_touching_a_store(tmp_path, platform):
    home = str(tmp_path / "store")
    cli = "from nodus.cli import main; sys.exit(main(sys.argv[1:]))\n"
    r = as_platform(platform, "sys.argv = ['nodus', 'tick']\n" + cli, home)
    assert r.returncode == 0 and not os.path.exists(home)  # a tick for a missing store never creates one
    for argv in (["submit", "--", "true"], ["ls"], ["slots", "2"], ["adopt", "--scan"], ["cancel", "1"]):
        r = as_platform(platform, f"sys.argv = ['nodus', *{argv!r}]\n" + cli, home)
        assert r.returncode == 2, (argv, r.stdout, r.stderr)
        assert "unsupported platform" in r.stderr and "Linux" in r.stderr, r.stderr
        assert not os.path.exists(home), f"{argv} created the store"
    r = as_platform(platform, "sys.argv = ['nodus', 'doctor']\n" + cli, home)
    assert r.returncode == 2 and "[FAIL] unsupported platform" in r.stdout and not os.path.exists(home)
    r = as_platform(platform, "sys.argv = ['nodus', '--version']\n" + cli, home)
    assert r.returncode == 0 and nodus.__version__ in r.stdout
    api = ("import nodus\ntry:\n    nodus.submit(['true'])\nexcept nodus.UnsupportedPlatformError as e:\n"
           "    print('refused:', e)\n")
    r = as_platform(platform, api, home)
    assert "refused: unsupported platform" in r.stdout, r.stderr
    assert not os.path.exists(home)
    r = as_platform(platform, "import nodus; print(nodus.__version__)", home)  # importing is fine anywhere
    assert r.returncode == 0 and r.stdout.strip() == nodus.__version__


def test_a_store_from_a_newer_nodus_is_refused_unchanged(tmp_path):
    home = tmp_path / "store"
    Store(str(home)).close()
    meta = json.loads((home / "store.json").read_text())
    assert meta["schema"] == SCHEMA and meta["created_by"] == f"nodus {nodus.__version__}"
    meta.update(schema=SCHEMA + 1, created_by="nodus 9.0")
    (home / "store.json").write_text(json.dumps(meta))
    before = sorted(p.name for p in home.rglob("*"))
    with pytest.raises(nodus.StoreVersionError, match="nodus 9.0"):
        Store(str(home))
    r = run_cli("submit", "--", "true", home=str(home))
    assert r.returncode == 2 and f"understands schema {SCHEMA}" in r.stderr
    assert sorted(p.name for p in home.rglob("*")) == before


def test_one_version_everywhere():
    v = nodus.__version__
    assert re.fullmatch(r"\d+\.\d+\.\d+((a|b|rc)\d+)?(\.post\d+)?(\.dev\d+)?", v), "not a canonical PEP 440 version"
    man = open(os.path.join(ROOT, "man", "nodus.1")).readline()
    assert f'"nodus {v}"' in man
    # the README's status and the newest CHANGELOG.md section name the last release; main is
    # X.Y.Z.devN between releases (installed from a commit), and they move at the next release
    with open(os.path.join(ROOT, "CITATION.cff")) as f:
        last = v if ".dev" not in v else re.search(r"^version: (\S+)$", f.read(), re.M).group(1)
    readme = open(os.path.join(ROOT, "README.md")).read()
    assert re.search(rf"Status: .*\({re.escape(last)}\)", readme)
    changelog = open(os.path.join(ROOT, "CHANGELOG.md")).read()
    assert re.search(r"^## (\S+)", changelog, re.M).group(1) == last
    pyproject = open(os.path.join(ROOT, "pyproject.toml")).read()
    assert 'dynamic = ["version"]' in pyproject and 'path = "src/nodus/__init__.py"' in pyproject
    assert subprocess.run([sys.executable, "-m", "nodus", "--version"], capture_output=True, text=True,
                          env=dict(os.environ, PYTHONPATH=SRC)).stdout.strip() == f"nodus {v}"


def test_doctor_reports_installation_legacy_data_and_active_jobs(home, tmp_path):
    fake_home = tmp_path / "user"
    (fake_home / ".nodus" / "logs").mkdir(parents=True)
    (fake_home / ".nodus" / "nodus.db").write_bytes(b"legacy")
    bindir = tmp_path / "bin"
    bindir.mkdir()
    other = bindir / "nodus"
    other.write_text("#!/opt/elsewhere/python\nprint('old')\n")
    other.chmod(0o755)
    env = dict(os.environ, HOME=str(fake_home), PATH=f"{bindir}{os.pathsep}{os.environ['PATH']}")
    j = api.submit(["sleep", "30"], store=Store(home), project="d", tier="detached", grace=1)
    r = subprocess.run([sys.executable, "-m", "nodus", "--home", home, "doctor", "--json"], capture_output=True,
                       text=True, env=dict(env, PYTHONPATH=SRC))
    f = json.loads(r.stdout)
    assert f["nodus"]["version"] == nodus.__version__ and f["nodus"]["package"].endswith("nodus")
    assert f["nodus"]["legacy_data"] == str(fake_home / ".nodus")
    assert f["nodus"]["executables"][0] == {"path": str(other), "interpreter": "/opt/elsewhere/python",
                                            "this": False}
    assert f["store"]["schema"] == SCHEMA and sum(f["store"]["active_jobs"].values()) == 1
    r = subprocess.run([sys.executable, "-m", "nodus", "--home", home, "doctor"], capture_output=True, text=True,
                       env=dict(env, PYTHONPATH=SRC))
    assert "legacy nodus 0.1.x" in r.stdout and "never reads or changes it" in r.stdout
    assert f"the first `nodus` on PATH is {other}" in r.stdout and "Don't upgrade" in r.stdout
    assert (fake_home / ".nodus" / "nodus.db").read_bytes() == b"legacy"
    api.cancel([j], Store(home))


@pytest.mark.parametrize("case,expect", [
    ("missing", "was built without os.pidfd_open"),
    ("enosys", "needs Linux 5.3 or later"),
    ("eperm", "a sandbox or seccomp policy"),
])
def test_doctor_names_the_real_pidfd_cause_and_does_not_fail_for_it(store, monkeypatch, case, expect):
    """B12: an interpreter without os.pidfd_open is not 'Python < 3.9', and nodus works without it."""
    import errno

    from nodus import doctor

    if case == "missing":
        monkeypatch.delattr(os, "pidfd_open", raising=False)
    else:
        code = errno.ENOSYS if case == "enosys" else errno.EPERM

        def refuse(pid, flags=0):
            raise OSError(code, os.strerror(code))
        monkeypatch.setattr(os, "pidfd_open", refuse, raising=False)
    why = doctor.pidfd_support()
    assert expect in why and "3.9" not in why
    f = doctor.facts(store)
    assert f["pidfd"] is False and f["pidfd_missing"] == why
    lines, worst = doctor.report(f)
    line = next(x for x in lines if "no pidfd" in x)
    assert "WARN" not in line
    assert worst == doctor.report(dict(f, pidfd=True, pidfd_missing=None))[1]  # does not change the exit code


def test_the_build_stays_reproducible_from_git_archive():
    """Sites build commits from `git archive` (no .git) with SOURCE_DATE_EPOCH and require the same
    wheel twice: keep hatchling alone, with no build hooks and the version in one file (no
    hatch-vcs or setuptools-scm, which need .git)."""
    try:
        import tomllib
    except ImportError:  # Python 3.10
        import tomli as tomllib
    with open(os.path.join(ROOT, "pyproject.toml"), "rb") as f:
        pp = tomllib.load(f)
    assert pp["build-system"]["build-backend"] == "hatchling.build"
    assert [r.split(">")[0].split("=")[0].strip() for r in pp["build-system"]["requires"]] == ["hatchling"]
    hatch = pp["tool"]["hatch"]
    assert hatch["version"] == {"path": "src/nodus/__init__.py"}
    assert not any("hooks" in t for t in hatch.get("build", {}).get("targets", {}).values())
    assert "hooks" not in hatch.get("build", {}) and "metadata" not in hatch
