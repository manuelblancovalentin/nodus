---
name: nodus-jobs
description: Run long or background commands on a Linux machine as supervised nodus jobs instead of `nohup`, `&`, `screen` or `tmux` — submit, wait, read logs, cancel, and read results as JSON. Use when a command will take more than a couple of minutes, must outlive the session, must run after another command finishes, or when the user mentions nodus.
---

# Running background jobs with nodus

nodus runs each command under its own supervisor, records what happened (exit code, CPU, memory,
output) and keeps it after you disconnect. Use it instead of `nohup cmd &`, `screen` or `tmux` for
anything long. Check it is installed with `nodus --version`; `nodus doctor` reports the isolation
tier (`systemd` is best: nothing the job spawns can escape `nodus cancel`).

## Core loop

```bash
nodus submit -n train --json -- python train.py --epochs 50   # {"id": 7, "state": "starting"}
nodus wait --json train          # blocks; stdout is JSON, exit code is the job's (see below)
nodus logs -n 50 train           # last 50 lines of output (stdout and stderr together)
```

- **Always name jobs** (`-n`). Every command accepts the name instead of the id. Names refer to the
  latest job with that name in the current project.
- **Put `--` before the command.** A command given as several words runs directly; to use shell
  syntax (pipes, `&&`, redirections) pass `--shell -- 'cmd1 | cmd2'`.
- **The project** defaults to `$NODUS_PROJECT`, then the git repository's name. Pass `-p` when
  running outside the repository the job belongs to.
- **Do not poll in a loop** with `sleep`; use `nodus wait` (with `--timeout SEC` if you must not
  block for long) and check `nodus ls -s active` for progress.
- **For a short command you want to wait for anyway**, `nodus run -- cmd` submits and waits in one
  step and exits with the job's exit code.

## Reading results

| Command | Use |
|---|---|
| `nodus ls --json [-p PROJECT] [-s active\|failed\|...]` | list jobs (array of objects: `id`, `name`, `state`, `exit_code`, `cpu_s`, `wall_s`, ...) |
| `nodus show --json JOB` | everything: spec, status, evidence, provenance (git commit, environment names) |
| `nodus wait --json JOB...` | `{"<id>": {"state": ..., "exit_code": ..., "evidence": [...]}}` |
| `nodus logs [-n N] [-f] JOB` | output; `-f` follows (don't use `-f` unattended: it never ends while the job runs) |
| `nodus tree JOB` | the dependency graph around a job or flow |

Human messages (`job train#7 succeeded`) go to stderr; stdout carries only the JSON.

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

## Slots and queueing

If the user has set limits (`nodus slots` shows them), a ready job may wait for a free slot: `ls`
shows it as `queued` (the state is still `waiting`), and `nodus show JOB` says why, e.g.
`waiting for 1 slot in the store pool (14/14 in use)`. That is normal, not an error. Raise a job's
priority with `nodus priority N JOB`. Jobs that need a resource also wait for capacity and for its
time window (`board window closed; opens 14:00`). Don't change the user's slot limits or resource
definitions (`nodus slots`, `nodus resource add/rm`) unless they ask; they affect every job in the
store.

## Stopping and retrying

```bash
nodus cancel train          # SIGTERM to the whole process tree, SIGKILL after --grace (default 30 s)
nodus rerun train           # new attempt of a finished job; waits for slots/dependencies like a new job
nodus archive train         # hide a finished job from ls (nothing is deleted)
```

Only cancel jobs you or the user started. Cancelling a flow cancels its tasks.

A rerun runs with *your* current environment (the original is not kept); `nodus show` records
how it differs. `unknown` jobs cannot be rerun: resolve them first. Reruns of `dependency_failed`
or `skipped` jobs are refused while their condition is still false (rerun the dependency first).

To look without affecting anything (no admission, no actions): `nodus --read-only ...`. For
blinded experiments, `--no-logs` (never opens job output) or `--progress-only` (also hides
commands, directories, evidence and messages). Report progress at most about once a second:
`nodus.progress()` or a line appended to `$NODUS_PROGRESS` costs microseconds, `nodus progress`
a few milliseconds.

## Work started outside nodus

To follow a process nodus did not start, use the `nodus-observe` skill (`nodus adopt`). Observed
jobs are read-only: never cancel, signal or depend on them.

## On a shared server

- A job gets the environment of the shell that submits it. Submit from the activated environment
  (venv, conda, modules), or let the job's command activate it itself. A rerun uses the
  environment of whoever reruns it, and nodus warns when it differs.
- Before promising that a job survives logout, check `nodus doctor` for linger.

## Useful submit options

`--needs gpu=2` (named resources the user defined: `nodus resource` lists them; with devices, the
job gets free ids in e.g. `CUDA_VISIBLE_DEVICES`, so don't set that variable yourself), `-P N` (priority: higher starts first when slots are limited), `--slots N` (weight; 0 never
waits), `--time-limit 2h`, `--grace SEC`, `--cwd DIR`, `-t TAG` (repeatable), `-s SCOPE` (namespace inside
the project), `--wait`, and dependencies: `--after JOB`, `--after-any JOB`, `--after-fail JOB` or
`--when 'COND'`. For conditions and whole graphs, see the `nodus-flows` skill.

## Progress

Inside a job, report progress so the user sees bars and an ETA: `nodus progress 3/10`,
`nodus progress 0.4 --step train -m "epoch 4"`, `nodus progress --steps prep train eval` (declare
milestones first), or append the same text to `$NODUS_PROGRESS` (`echo 'train 3/10' >>
"${NODUS_PROGRESS:-/dev/null}"`: the default keeps the line harmless outside nodus, where the
variable is unset). Python: `nodus.progress(3, 10, step="train")`, `nodus.track(iterable)`. These
do nothing outside nodus, so adding them to scripts you write is safe. `nodus show JOB` prints a
job's milestones.

## Don'ts

- Don't wrap the command in `nohup`, `setsid` or `&`; nodus already detaches it.
- Don't read files under `~/.local/state/nodus` directly; use `show --json` and `logs`.
- Don't `kill` a job's PID yourself; `nodus cancel` stops the whole tree and records why.
- Never stop, signal or restart an observed (adopted) process: it is not nodus' or yours.
- Don't open the panel (`nodus` with no arguments, or `nodus watch`) from an agent: it is
  interactive. Suggest it to the user instead.
