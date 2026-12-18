"""`nodus agents`: installing the skills for coding agents and the AGENTS.md block."""

import os

from .conftest import nodus as cli


def test_install_copies_skills_and_updates_only_nodus_ones(home, tmp_path):
    dest = tmp_path / "proj"
    other = dest / ".claude" / "skills" / "someone-else"
    other.mkdir(parents=True)
    (other / "SKILL.md").write_text("not ours")
    r = cli("agents", "install", "--project-dir", str(dest), home=home, check=True)
    skills = dest / ".claude" / "skills"
    names = sorted(p.name for p in skills.iterdir())
    assert "nodus-jobs" in names and "someone-else" in names
    assert "nodus-jobs: installed" in r.stdout and "AGENTS.md" in r.stderr
    (skills / "nodus-jobs" / "SKILL.md").write_text("old")
    r = cli("agents", "install", "--dir", str(skills), "--dry-run", home=home, check=True)
    assert "nodus-jobs: would be updated" in r.stdout and "nodus-flows: would be unchanged" in r.stdout
    assert (skills / "nodus-jobs" / "SKILL.md").read_text() == "old"  # dry run
    cli("agents", "install", "--dir", str(skills), "-q", home=home, check=True)
    assert (skills / "nodus-jobs" / "SKILL.md").read_text() != "old"
    assert (other / "SKILL.md").read_text() == "not ours"
    assert not any(p.name.endswith(".nodus-new") for p in skills.iterdir())


def test_snippet_and_path(home):
    text = cli("agents", "snippet", home=home, check=True).stdout
    assert text.startswith("## Long-running commands: nodus") and "nodus wait" in text and "nohup" in text
    path = cli("agents", "path", home=home, check=True).stdout.strip()
    assert os.path.isfile(os.path.join(path, "nodus-jobs", "SKILL.md"))
