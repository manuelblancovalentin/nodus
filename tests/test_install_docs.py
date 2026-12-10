"""The install instructions must not send people to PyPI's legacy 0.1.1."""

import os
import re

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def test_readme_installs_a_pinned_commit_not_the_legacy_pypi_package():
    text = open(os.path.join(ROOT, "README.md")).read()
    install = text.split("## Install", 1)[1].split("\n## ", 1)[0]
    commands = [ln.split("#")[0].strip() for ln in re.findall(r"```bash\n(.*?)```", install, re.S)[0].splitlines()]
    assert "pip install nodus" not in commands and "pipx install nodus" not in commands
    assert any("git+https://github.com/manuelblancovalentin/nodus@<COMMIT>" in c for c in commands)
    assert "0.1.1" in install  # the warning names the legacy version
