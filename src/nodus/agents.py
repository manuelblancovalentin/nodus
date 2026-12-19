"""Setting nodus up for AI coding agents: copy the skills where an agent finds them, and print the
block for a project's AGENTS.md or CLAUDE.md. See docs/agents.md."""

from __future__ import annotations

import os
import shutil

TARGETS = {
    # name: (directory for --user, directory inside a project for --project)
    "claude": ("~/.claude/skills", ".claude/skills"),
}

SNIPPET = """\
## Long-running commands: nodus

This machine runs long jobs with [nodus](https://github.com/manuelblancovalentin/nodus).

- Run anything that takes more than a minute or must outlive this session with
  `nodus submit -n NAME -- CMD`, not `nohup`, `&`, `screen` or `tmux`. Name jobs; refer to them
  by name.
- Chain work with conditions instead of waiting yourself: `--after NAME`, or
  `--when 'ok(a) && ok(b)'`, `delay(ok(a), "5m")`, `check(a, "verified")`, `exists("/abs/DONE")`.
- To learn when work ends, run `nodus wait NAME` (`--tree` for everything after it, `--any` for
  the first) as a background command and continue when it returns; its exit code is the job's.
  Never poll with `sleep`.
- Read with `--json`: `nodus ls --json`, `nodus show --json NAME`, `nodus logs NAME`,
  `nodus recap --json` (what ended since the user last looked).
- A job's state is evidence-based: report `lost` or `unknown` as such, never as success.
- Only cancel, rerun or archive jobs you or the user started. Never change another user's jobs.
- If nodus lacks something you need, post it on GitHub yourself, then tell the user the URL;
  nothing private in it. How: https://github.com/manuelblancovalentin/nodus/blob/main/docs/agents.md#asking-for-a-feature
"""


def skills_dir() -> str | None:
    from ._paths import paths

    return paths().get("skills")


def skill_names(src: str) -> list[str]:
    return sorted(d for d in os.listdir(src)
                  if d.startswith("nodus-") and os.path.isfile(os.path.join(src, d, "SKILL.md")))


def destination(target: str | None, project: str | None, directory: str | None) -> str:
    if directory:
        return os.path.abspath(os.path.expanduser(directory))
    user, proj = TARGETS[target or "claude"]
    if project:
        return os.path.join(os.path.abspath(os.path.expanduser(project)), proj)
    return os.path.expanduser(user)


def install(dest: str, dry_run: bool = False) -> list[tuple[str, str]]:
    """Copy every nodus-* skill into *dest*, replacing older copies of those skills only.
    Returns [(skill, 'installed'|'updated'|'unchanged')]."""
    src = skills_dir()
    if not src or not os.path.isdir(src):
        raise RuntimeError("this installation has no agent skills (nodus paths skills); reinstall nodus, "
                           "or copy skills/ from a checkout")
    out = []
    for name in skill_names(src):
        target = os.path.join(dest, name)
        new = open(os.path.join(src, name, "SKILL.md"), "rb").read()
        old_path = os.path.join(target, "SKILL.md")
        old = open(old_path, "rb").read() if os.path.isfile(old_path) else None
        what = "installed" if old is None else ("unchanged" if old == new else "updated")
        if not dry_run and what != "unchanged":
            os.makedirs(dest, exist_ok=True)
            tmp = target + ".nodus-new"
            shutil.rmtree(tmp, ignore_errors=True)
            shutil.copytree(os.path.join(src, name), tmp)
            if os.path.isdir(target):
                shutil.rmtree(target)
            os.rename(tmp, target)
        out.append((name, what))
    return out
