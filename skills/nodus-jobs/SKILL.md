---
name: nodus-jobs
description: Run long or background commands on a Linux machine as supervised nodus jobs instead of `nohup`, `&`, `screen` or `tmux` — submit, wait, read logs, cancel, and read results as JSON. Use when a command will take more than a couple of minutes, must outlive the session, must run after another command finishes, or when the user mentions nodus.
---

# Running background jobs with nodus

nodus runs each command under its own supervisor and records what happened (exit code, CPU,
memory, output), even after you disconnect. Check it is installed with `nodus --version`;
`nodus doctor` reports the isolation tier (`systemd` is best: nothing the job spawns escapes
`nodus cancel`).

## Core loop

```bash
nodus submit -n train --json -- python train.py --epochs 50   # {"id": 7, "ref": "@myrepo/train", "state": "starting"}
nodus wait --json train          # blocks; stdout is JSON, exit code is the job's (see below)
nodus logs -n 50 train           # last 50 lines of output
```

- **Always name jobs** (`-n`). Every command accepts the name (the latest job with that name in
  the current project) instead of the id.
- **Put `--` before the command.** For shell syntax (pipes, `&&`, redirections) pass
  `--shell -- 'cmd1 | cmd2'`.
- **The project** defaults to `$NODUS_PROJECT`, then the git repository's name. Outside that
  repository, pass `-p` (and `-s`) to any command, or use the full reference `submit` prints
  (`@project/scope/name`).
- **Do not poll** with `sleep`: run `nodus wait JOB` (`--tree`, `--any`, `--timeout 2h`) as a
  background command, which returns when work ends.
- `nodus run -- cmd` submits and waits in one step, exiting with the job's exit code.

## Reading results

| Command | Use |
|---|---|
| `nodus ls --json [-p PROJECT] [-s active\|failed\|...]` | list jobs (array of objects: `id`, `name`, `state`, `exit_code`, `cpu_s`, `wall_s`, ...) |
| `nodus show --json JOB` | everything: spec, status, `progress` (`phase`, `done`, `total`, `checks`), evidence, provenance |
| `nodus wait --json JOB...` | `{"<id>": {"state": ..., "exit_code": ..., "evidence": [...]}}` |
| `nodus logs [-n N] [-f] JOB` | output; `--file 1`: a tool's own log (`submit --also-log`); never `-f` unattended |
| `nodus tree JOB` | the dependency graph around a job or flow |

Human messages go to stderr; stdout carries only the JSON.

### States

- **Waiting and active:** `waiting` (condition not met yet), `starting`, `running`, `stopping`.
- **Finished:** `succeeded`, `failed`, `cancelled`, `timed_out`, `failed_to_start`,
  `dependency_failed` (a condition can never hold because something failed), `skipped` (an untaken
  branch, not an error).
- **Needs a human:** `lost`, `unknown` and `running_unsupervised` mean nodus has no recorded exit
  status. Read the `evidence` field and see the `nodus-diagnose` skill. Never report these as
  success.

### Exit codes of `nodus run` and `nodus wait`

The job's own code for succeeded/failed (128+N if killed by signal N); otherwise 120 cancelled,
121 timed_out, 123 dependency_failed/skipped, 124 failed_to_start, 125 lost, 126 unknown. `2` is a
usage error, such as an unknown job name. `wait --timeout` also exits 124 when it times out, so use
`--json` to tell the two apart.

## Waiting for slots

A ready job may wait for a slot or resource the user limited: `ls` shows it as `queued` (`held`
when only a newer nodus may start it), and `nodus show JOB` says why. That is normal, not an
error. Slots, priorities, resources, submit options, progress reporting and blinded viewing are
in the `nodus-scheduling` skill.

## Stopping and retrying

```bash
nodus cancel train          # SIGTERM to the whole process tree, SIGKILL after --grace (default 30 s)
nodus rerun train           # new attempt of a finished job; waits for slots/dependencies like a new job
nodus archive train         # hide a finished job from ls (nothing is deleted; old ones are archived automatically)
```

Only cancel jobs you or the user started. Cancelling a flow cancels its tasks.

A rerun runs with *your* current environment; `nodus show` records how it differs. `unknown` jobs cannot be rerun: resolve them first. Reruns of `dependency_failed`
or `skipped` jobs are refused while their condition is still false (rerun the dependency first).

To look without affecting anything: `nodus --read-only ...`.

## Work started outside nodus

To follow a process nodus did not start, use the `nodus-observe` skill (`nodus adopt`). Observed
jobs are read-only: never cancel, signal or depend on them.

## Don'ts

- Don't wrap the command in `nohup`, `setsid` or `&`; nodus already detaches it.
- Don't read files under `~/.local/state/nodus` directly; use `show --json` and `logs`.
- Don't `kill` a job's PID yourself; `nodus cancel` stops the whole tree and records why.
- Never stop, signal or restart an observed (adopted) process: it is not nodus' or yours.
- Don't open the panel (`nodus` with no arguments, or `nodus watch`) from an agent: it is
  interactive. Suggest it to the user instead.
