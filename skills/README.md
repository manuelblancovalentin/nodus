# Agent skills for nodus

These skills teach coding agents (Claude Code and other tools that read `SKILL.md` files) to use
nodus correctly. Agents can then use it instead of `nohup`/`&` for long commands, build dependency
graphs, and report job failures honestly.

| Skill | For |
|---|---|
| [`nodus-jobs`](nodus-jobs/SKILL.md) | submitting, waiting, logs, cancel, rerun; JSON output, states and exit codes |
| [`nodus-flows`](nodus-flows/SKILL.md) | conditions, flows (TOML/JSON on stdin), matrix sweeps, scopes |
| [`nodus-python`](nodus-python/SKILL.md) | the Python API: `JobManager`/`Project`/`Scope`, `Job`, `& \| ^ ~` conditions |
| [`nodus-diagnose`](nodus-diagnose/SKILL.md) | why a job failed, is stuck, or ended `lost`/`unknown` |
| [`nodus-scheduling`](nodus-scheduling/SKILL.md) | slots, priorities, queued and held jobs, resources, submit options, environment, progress, blinded viewing |
| [`nodus-observe`](nodus-observe/SKILL.md) | watching a process nodus did not start, read-only: adopt, progress, outcomes |

## Install

The skills are installed with the package. From 0.3.0:

```bash
nodus agents install                    # Claude Code, every project: ~/.claude/skills
nodus agents install --project-dir .    # one project: ./.claude/skills
nodus agents install --dir PATH         # any agent that reads SKILL.md folders
nodus agents snippet >> AGENTS.md       # the rules, for agents that read AGENTS.md or CLAUDE.md
```

With an older nodus, copy them by hand:
`mkdir -p ~/.claude/skills && cp -r "$(nodus paths skills)"/nodus-* ~/.claude/skills/`.
See [docs/agents.md](../docs/agents.md).

## Tests

Each skill has two test files beside its `SKILL.md`, contributed by the Kona deployment:
- `smoke.sh` runs the skill's own commands with the real nodus in a scratch store and checks the
  results (exit codes, states, logs). It needs bash and no privileges, writes nothing outside a
  temporary folder, and takes a few seconds. To check an installed version:

  ```bash
  NODUS_BIN="$(command -v nodus)" bash "$(nodus paths skills)/nodus-jobs/smoke.sh"
  ```

- `golden.jsonl` holds the questions an agent should be able to answer from the skill, with the
  facts each answer needs. `tests/test_skills.py` checks that the skill still states every fact,
  and runs every `smoke.sh` on both isolation tiers.

Agents load only `SKILL.md`, so copying a whole skill folder brings the tests along harmlessly.

Agents changing nodus itself get [`.claude/skills/nodus-dev`](../.claude/skills/nodus-dev/SKILL.md)
automatically when they work in this repository.
