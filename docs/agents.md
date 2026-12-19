# Using nodus with AI coding agents

Coding agents (Claude Code, Codex, Cursor and others) run long commands badly on their own: `nohup`
and `&` lose the process when the session ends, `sleep` loops waste time and tokens, and an exit
code alone says nothing about a crash or a reboot. nodus gives them a durable, queryable record
instead, and lets them chain work and be woken when it ends.

## Setting it up

```bash
nodus agents install                         # Claude Code: the skills into ~/.claude/skills
nodus agents install --project-dir .         # or into this project's .claude/skills
nodus agents install --dir PATH              # any agent that reads SKILL.md folders
nodus agents snippet >> AGENTS.md            # the rules, for agents that read AGENTS.md or CLAUDE.md
```

`install` replaces only `nodus-*` skills, so other skills are left alone; run it again after
upgrading nodus (`--dry-run` shows what would change). The skills are installed with the package
(`nodus agents path`); see [skills/README.md](../skills/README.md) for what each one covers.

## What an agent should do

These are the rules the snippet gives, and what the skills teach in detail.

| Situation | Do | Not |
|---|---|---|
| A command takes more than a minute, or must outlive the session | `nodus submit -n NAME -- CMD` | `nohup`, `&`, `screen`, `tmux` |
| Work depends on other work | `--after NAME`, `--when 'ok(a) && ok(b)'` | wait, then submit |
| It should start a while after something else | `--when 'delay(ok(a), "5m")'` | `sleep 300 && ...` |
| It needs evidence beyond an exit code | `check(a, "verified")` (a named check the job records), `exists("/abs/path/DONE")` | read results to decide |
| You need to know when work ends | `nodus wait NAME` as a **background** command; `--tree`, `--any` | `sleep` loops, polling `ls` |
| Something should happen when a job ends | `nodus submit --on-end 'CMD' -- ...` | a watcher process |
| Reading state | `--json` on `ls`, `show`, `wait`, `recap`, `stats` | parsing the table output |
| Catching up | `nodus recap --json` | scrolling logs |
| A job ended `lost` or `unknown` | report it as such; `nodus show NAME` gives the evidence | call it a success |
| Jobs you did not start | leave them alone | cancel, rerun or archive them |

**Being woken.** Agent harnesses that run background commands (Claude Code's background Bash, for
example) notify the agent when the command exits. `nodus wait` exits when the jobs end, with the
first failure's exit code, so one background `nodus wait --tree NAME` replaces any amount of
polling. For a person, `nodus watch --bell` rings the terminal bell instead.

**Blinded and confidential work.** Some projects must not show results to whoever is looking (an
agent included). `nodus --progress-only` and `nodus blinded` show only states and progress
counts, and condition paths are hidden; see [confidentiality.md](confidentiality.md).

## Asking for a feature

When nodus gets in an agent's way, the agent posts it on GitHub itself, then tells its user the
URL in one line. It carries on with its own work meanwhile and never waits for an answer. (An
agent whose user has said not to post tells the user instead.)

| The agent has | It posts |
|---|---|
| a concrete missing feature | an issue, labels `enhancement` and `from-agent` |
| a bug | an issue, labels `bug` and `from-agent` |
| a "how do I…" question the docs don't answer | a [Discussion](https://github.com/manuelblancovalentin/nodus/discussions) in Q&A |
| an idea it can't yet make concrete | a Discussion in Ideas |

```bash
gh issue list --repo manuelblancovalentin/nodus --state all --search "KEYWORDS"   # already asked?
gh issue create --repo manuelblancovalentin/nodus --label enhancement --label from-agent \
  --title "Short description of the capability" --body-file request.md
```

If an issue already covers it, the agent adds its case with `gh issue comment` instead. `gh` has
no discussion command: the agent opens one on the Discussions page, or with `gh api graphql`
(`createDiscussion`).

A good request says what the agent was trying to do, what got in the way, what it would like
(the commands it imagines), the workarounds it tried, and the nodus version (`nodus --version`).
One problem per post, never twice. It must contain **nothing private**: no project, job, host,
path, data, result or person's name. Describe the situation in neutral terms ("a training run",
"a marker file"). Everything posted is public and permanent; if the problem can't be described
without private details, the agent tells its user instead of posting.

## What nodus promises agents

- **JSON and exit codes are public interface.** From 0.2.0, `--json` keys and exit codes change
  only as [compatibility.md](compatibility.md) allows (no breaking changes in 0.2.x; a removal is
  deprecated for a minor release first); the human-readable output may change at any time. Exit codes are
  listed in [the guide](guide.md#exit-codes) and `man nodus`.
- **States need evidence.** `succeeded` and `failed` only come with an exit record; otherwise a job
  is `lost`, `running_unsupervised` or `unknown`, with evidence lines saying why.
- **Nothing runs twice by accident.** `unknown` jobs cannot be rerun until someone resolves them.
- **Read-only means read-only.** `nodus --read-only` never admits, cancels, archives or changes
  anything, so an agent can inspect a store it must not touch.
