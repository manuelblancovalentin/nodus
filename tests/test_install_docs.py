"""The install instructions must not send people to PyPI's legacy 0.1.1."""

import os
import re

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _version():
    """The version the install docs tell people to install: main's, or between releases (main at
    X.Y.Z.devN) the last release's, which CITATION.cff names."""
    v = re.search(r'__version__ = "([^"]+)"', open(os.path.join(ROOT, "src", "nodus", "__init__.py")).read())[1]
    if ".dev" in v:
        v = re.search(r"^version: (\S+)$", open(os.path.join(ROOT, "CITATION.cff")).read(), re.M)[1]
    return v


def test_readme_installs_the_pinned_release_not_the_legacy_pypi_package():
    text = open(os.path.join(ROOT, "README.md")).read()
    install = text.split("## Install", 1)[1].split("\n## ", 1)[0]
    commands = [ln.split("#")[0].strip() for ln in re.findall(r"```bash\n(.*?)```", install, re.S)[0].splitlines()]
    assert "pip install nodus" not in commands and "pipx install nodus" not in commands  # the block names the version
    for tool in ("pipx install", "uv tool install", "pip install"):
        assert f'{tool} "nodus=={_version()}"' in commands
    assert "0.1.1" in install  # the warning names the legacy version


def test_install_guide_names_the_current_version():
    text = open(os.path.join(ROOT, "docs", "install.md")).read()
    assert f'pipx install "nodus=={_version()}"' in text


def test_install_guide_covers_personal_and_global_pipx():
    text = open(os.path.join(ROOT, "docs", "install.md")).read()
    readme = open(os.path.join(ROOT, "README.md")).read()
    glob = f'sudo pipx install --global "nodus=={_version()}"'
    assert glob in text and glob in readme
    assert 'sudo pipx install --global --force "nodus==<version>"' in text  # upgrade and rollback by version
    assert "install_system_wide.sh" not in text.replace("`tools/install_system_wide.sh` (0.2.0a2) is retired", "")
    assert not os.path.exists(os.path.join(ROOT, "tools", "install_system_wide.sh"))  # pipx replaces it


def test_managed_profile_uses_pipx_locks_pins_and_an_atomic_switch():
    """Profile 3 (docs/deploy.md): the commands an administrator runs, with the lock file names the
    release workflow publishes (tools/release_check.py lock_name)."""
    import importlib.util

    spec = importlib.util.spec_from_file_location("rc", os.path.join(ROOT, "tools", "release_check.py"))
    rc = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(rc)
    v = _version()
    install = open(os.path.join(ROOT, "docs", "install.md")).read()
    assert f"--suffix=-{v}" in install and f'--lock {rc.lock_name(v, "3.12")} "nodus=={v}"' in install
    assert f"sudo pipx pin --global nodus-{v}" in install
    deploy = open(os.path.join(ROOT, "docs", "deploy.md")).read()
    for cmd in ('pipx install --global --python "$PY" --suffix="-$V" --lock "$LOCK" "nodus==$V"',
                'pipx pin --global "nodus-$V"', "LOCK=pylock.nodus-${V//./-}-py312.toml",
                "mv -T /usr/local/bin/.nodus.new /usr/local/bin/nodus",
                "gh attestation verify", "release_check.py lock-verify", 'pipx uninstall --global "nodus-$OLD"'):
        assert cmd in deploy, cmd
    assert rc.lock_name("1.2.3", "3.12") == "pylock.nodus-1-2-3-py312.toml"  # what ${V//./-} gives
