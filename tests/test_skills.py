"""The agent skills stay true to the CLI: valid frontmatter, and every `nodus` command and option
they show exists. An agent loads a skill whole and trusts it, so a removed option in a skill is a
bug (as in the Kona report's 2.1, the same drift in a hint)."""

import json
import os
import re
import shutil
import subprocess
import sys

import pytest

from .conftest import TIERS
from nodus.cli import build_parser

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SKILLS = sorted(d for d in os.listdir(os.path.join(ROOT, "skills")) if os.path.isdir(os.path.join(ROOT, "skills", d)))


def _subparsers():
    p = build_parser()
    action = next(a for a in p._actions if a.__class__.__name__ == "_SubParsersAction")
    return p, action.choices


def _commands(text):
    """`nodus ...` command lines from code blocks and inline code."""
    out = []
    for block in re.findall(r"```(?:bash|sh)?\n(.*?)```", text, re.S):
        out += [ln.split("#")[0].strip() for ln in block.replace("\\\n", " ").splitlines()]
    out += re.findall(r"`(nodus [^`]+)`", text)
    return [c for c in out if c.startswith("nodus ")]


def test_every_skill_is_listed_and_shipped():
    readme = open(os.path.join(ROOT, "skills", "README.md")).read()
    assert len(SKILLS) == 6
    for s in SKILLS:
        assert f"[`{s}`]({s}/SKILL.md)" in readme, s
        for f in ("smoke.sh", "golden.jsonl"):
            assert os.path.isfile(os.path.join(ROOT, "skills", s, f)), (s, f)


@pytest.mark.parametrize("skill", SKILLS)
def test_skill_frontmatter_and_commands(skill):
    text = open(os.path.join(ROOT, "skills", skill, "SKILL.md")).read()
    m = re.match(r"---\nname: (.+)\ndescription: (.+)\n---\n", text)
    assert m and m.group(1) == skill and len(m.group(2)) > 40, skill
    parser, subs = _subparsers()
    top = {o for a in parser._actions for o in a.option_strings}
    checked = 0
    for cmd in _commands(text):
        words = cmd.split()[1:]
        while words and words[0].startswith("-"):  # global options before the command
            assert words.pop(0).split("=")[0] in top, cmd
        if not words or words[0] not in subs:
            assert not words or not re.fullmatch(r"[a-z-]+", words[0]) or words[0] in subs, (skill, cmd)
            continue
        opts = {o for a in subs[words[0]]._actions for o in a.option_strings} | top
        for w in words[1:]:
            if w == "--":  # the job's own command follows
                break
            if re.fullmatch(r"--?[a-zA-Z][\w-]*(=.*)?", w):
                assert w.split("=")[0] in opts, (skill, cmd, w)
        checked += 1
    if skill != "nodus-python":  # the Python API skill shows Python, not commands
        assert checked >= 3, (skill, checked)


@pytest.mark.parametrize("skill", SKILLS)
def test_skill_fits_in_an_agents_budget(skill):
    """Kona's collection limits a skill to about 800 words: an agent loads the whole file."""
    words = len(open(os.path.join(ROOT, "skills", skill, "SKILL.md")).read().split())
    assert words <= 800, (skill, words)


# Kona's tests, kept beside each skill: `smoke.sh` runs the skill's own commands with the real
# nodus in a scratch store; `golden.jsonl` holds the questions and facts their retrieval tests
# expect each skill to answer.

@pytest.mark.parametrize("skill", SKILLS)
def test_golden_facts_are_in_the_skill(skill):
    text = open(os.path.join(ROOT, "skills", skill, "SKILL.md")).read()
    rows = [json.loads(line) for line in open(os.path.join(ROOT, "skills", skill, "golden.jsonl"))
            if line.strip()]
    assert rows, skill
    for r in rows:
        assert r["id"].startswith(f"skill-{skill}-") and r["q"] and r["pages"] == [f"skills/{skill}"], r
        missing = [f for f in r["facts"] if f not in text]
        assert not missing, (r["id"], missing)  # the skill no longer says what the question needs


def _nodus_command():
    """The `nodus` command installed beside this interpreter (the venv being tested)."""
    return shutil.which("nodus", path=os.path.dirname(sys.executable))


@pytest.mark.skipif(not shutil.which("bash") or not os.path.exists("/usr/bin/python3"),
                    reason="the smoke tests need bash and /usr/bin/python3")
@pytest.mark.parametrize("tier", TIERS)
@pytest.mark.parametrize("skill", SKILLS)
def test_skill_smoke(skill, tier, tmp_path):
    nodus = _nodus_command()
    if not nodus:
        pytest.skip("no nodus command beside this Python (install the package to run the smoke tests)")
    env = {k: v for k, v in os.environ.items() if not k.startswith("NODUS_")}
    env.update(NODUS_BIN=nodus, NODUS_TIER=tier, TMPDIR=str(tmp_path))
    r = subprocess.run(["bash", os.path.join(ROOT, "skills", skill, "smoke.sh")], env=env, cwd=tmp_path,
                       capture_output=True, text=True, timeout=300)
    assert r.returncode == 0 and "FAIL" not in r.stdout, r.stdout + r.stderr
    assert r.stdout.count("ok   ") >= 2 and "skip" not in r.stdout.split("\n", 1)[0], r.stdout
    left = subprocess.run(["pgrep", "-f", str(tmp_path)], capture_output=True, text=True).stdout
    assert not left, f"processes left from {tmp_path}: {left}"
