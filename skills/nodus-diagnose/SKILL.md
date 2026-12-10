---
name: nodus-diagnose
description: Investigate nodus jobs that failed, timed out, never started, are stuck waiting, or ended lost/unknown/running_unsupervised — read evidence, logs and conditions, then rerun, cancel or record the outcome. Use when a nodus job did not do what was expected or the user asks why a job failed or is stuck.
---

# Diagnosing nodus jobs

Start with the evidence. Don't guess:

```bash
nodus show JOB                 # state, evidence lines, command, cwd, condition, attempts, provenance
nodus show --json JOB          # same, machine-readable: .status.evidence, .status.exit_code, ...
nodus logs -n 100 JOB          # end of the output (stdout+stderr)
nodus tree JOB                 # neighbours: what it waits on, what waits on it
```

## By state

| State | Meaning | What to do |
|---|---|---|
| `failed` | exit code ≠ 0, or killed by a signal | Read the logs. A signal such as `SIGKILL` with high memory in `show` usually means the kernel's out-of-memory killer. Fix the cause, then `nodus rerun JOB`. |
| `timed_out` | hit `--time-limit` | Raise the limit, or check the logs for a hang. |
| `failed_to_start` | the supervisor could not start the command | The evidence says why: command not found, bad `cwd`, or the unit failed. Check with `nodus doctor`. |
| `queued` in `ls` (state `waiting`) | ready, but held back by slot limits, a resource's capacity or closed window, or a flow's `max_parallel` | `nodus show JOB` gives the reason; `nodus slots` shows the pools. Raise the priority (`nodus priority N JOB`) or wait; change limits only if the user asks. |
| `waiting` (for long) | its condition is not true yet | `nodus show` prints the condition with each atom marked ✓/✗/…. Look for a dependency that is still running or a time window. Running `nodus tick` forces an admission pass. |
| `dependency_failed` | the condition can never hold because something failed | Fix and rerun the failed upstream job, then `nodus rerun` this one (refused while its condition is still false; `--ignore-condition` only if the user wants it run regardless). A flow with such a task is `failed`. |
| `skipped` | an untaken branch (e.g. `--after-fail` of a job that succeeded) | Nothing; this is normal. |
| `cancelled` with termination `stopped_by_policy` (exit 122) | a resource window closed while it ran (`on_close = stop`) | Rerun inside a window, or with `--within-window --time-limit ...` so it only starts when it fits. |
| `cancelled` | someone ran `nodus cancel` | `events` in `show --json` records when. |
| `lost` | the supervisor vanished without an exit record (reboot, OOM-killed shim) | Check the logs for how far it got. Then `nodus rerun JOB`, or record the truth: `nodus resolve --as failed --note "..." JOB`. |
| `unknown` | the evidence is contradictory or incomplete | Read the evidence lines. Never assume success. A rerun is refused until it is resolved (it may still be running). Resolve only with real proof, such as output files or the process being gone. |
| `running_unsupervised` | the job's processes live on but the supervisor is gone | `nodus cancel JOB` still stops them (verified by PID and start time). For an *observed* job (see below) its watcher stopped: `nodus adopt PID --job JOB` watches it again. |

**Observed jobs** (`show` says `observed`: adopted with `nodus adopt`) belong to whoever started
them. nodus never signals them; `cancel` and `rerun` refuse, and you must not stop them either.
They end `unknown` when the process disappears without a completion record from its owner: that
is not a failure, only the observation ended. A `checkpoint` or `retry` termination means the
owner stopped it to resume later. Check the outputs, then
`nodus resolve`, or tell the user.

States marked with `*` in `ls` were resolved by hand with `nodus resolve`.

## Common causes

- **Command not found or wrong environment.** The job runs with the environment captured at submit
  time. Submit from the activated virtualenv or conda environment, or use absolute paths.
- **Wrong directory.** The job runs in the `cwd` captured at submit time. Check with `nodus show`
  and set it with `--cwd`.
- **Shell syntax in a list command.** `nodus submit -- a | b` pipes nodus's own output. Use
  `--shell -- 'a | b'`.
- **A name pointing at an old job.** Names mean the latest job with that name *at submit time*, and
  `nodus show` lists the resolved ids. Use an absolute path (`@project/name`) or an id to be explicit.
- **Daemons left behind.** By default nodus kills whatever the job leaves running when it exits
  (`--allow-daemons` keeps them). The evidence then says "N leftover process(es) killed".

## Rules

- Don't edit or delete files under the store (`~/.local/state/nodus`). If the index looks wrong,
  `nodus reindex` rebuilds it from the files.
- Don't kill PIDs by hand. Use `nodus cancel`.
- Never `resolve --as succeeded` without evidence the work actually completed. Put that evidence in
  `--note`.
- Report `lost`/`unknown` honestly to the user, with the evidence lines.
