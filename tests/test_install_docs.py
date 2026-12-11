"""The install instructions must not send people to PyPI's legacy 0.1.1."""

import os
import re

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _version():
    return re.search(r'__version__ = "([^"]+)"', open(os.path.join(ROOT, "src", "nodus", "__init__.py")).read())[1]


def test_readme_installs_the_pinned_release_not_the_legacy_pypi_package():
    text = open(os.path.join(ROOT, "README.md")).read()
    install = text.split("## Install", 1)[1].split("\n## ", 1)[0]
    commands = [ln.split("#")[0].strip() for ln in re.findall(r"```bash\n(.*?)```", install, re.S)[0].splitlines()]
    assert "pip install nodus" not in commands and "pipx install nodus" not in commands
    for tool in ("pipx install", "uv tool install", "pip install"):
        assert f'{tool} "nodus=={_version()}"' in commands
    assert "0.1.1" in install  # the warning names the legacy version


def test_install_guide_names_the_current_version():
    text = open(os.path.join(ROOT, "docs", "install.md")).read()
    assert f'pipx install "nodus=={_version()}"' in text
