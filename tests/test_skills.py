"""The agent skills stay true to the CLI: valid frontmatter, and every `nodus` command and option
they show exists. An agent loads a skill whole and trusts it, so a removed option in a skill is a
bug (as in the Kona report's 2.1, the same drift in a hint)."""

import os
import re

import pytest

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
    assert len(SKILLS) == 5
    for s in SKILLS:
        assert f"[`{s}`]({s}/SKILL.md)" in readme, s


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
