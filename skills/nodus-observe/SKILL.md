---
name: nodus-observe
description: Watch a long-running process that nodus did not start (a `nohup` run, another tool's runner) as a read-only nodus job, with its progress, resource use and outcome — `nodus adopt`, `observations`, `unobserve`, `resolve`. Use when the user wants to follow, record or be notified about work already running outside nodus.
---

# Observing work nodus did not start

`nodus adopt PID` registers a process nodus did not start as an *observed* job. It appears in
`nodus ls`, `show` and the panel with its progress, CPU and memory. Observation is strictly
read-only: nodus never signals, cancels, restarts, retries or limits the process or its children.

## Rules

- **Adopt only processes the user asked you to**, and only their own. Always `--dry-run` first and
  show the user what would be recorded.
- **Never stop, signal or restart an observed process.** `cancel`, `rerun` and `priority` refuse it;
  don't work around that with `kill`.
- **Nothing can depend on it.** `--after`, `--when` and flows refuse an observed job. To run
  something after it, wait for its outcome, then submit.
- **A vanished process proves nothing.** It ends the observation as `unknown`, even after exit 0.
  Only the owner's completion record (`--completion-file`) establishes success or failure. Never
  report an `unknown` observation as succeeded.

## Commands

```bash
nodus adopt --scan                                  # your background processes nodus does not know
nodus adopt 4242 -n train -p vision --dry-run       # what would be recorded
nodus adopt 4242 -n train -p vision --completion-file runs/a/done.json --progress-from tqdm
nodus observations --json                           # identity, liveness, attempts, outcome
nodus show @vision/train --json
nodus unobserve @vision/train                       # stop watching; the process is untouched
```

- **Completion record:** a JSON file its owner writes, with `exit_code`/`returncode` or a `status`
  (`completed`, `failed`, `checkpoint`, `retry`...). `--completion-map status=result.state` points
  at other fields. A record older than the process, or written more than 10 minutes after it ended,
  is taken to be another run's; when runs reuse one path, map the record's attempt id
  (`--completion-map attempt_id=FIELD` with `--external-attempt ID`), which ignores file times.
- **Progress from what it already writes:** `--progress-from tqdm` (bars in its log),
  `--progress-regex 'epoch (?P<done>\d+)/(?P<total>\d+)'`, or `--progress-file state.json`
  (`.jsonl`: events) with `--progress-map done=epoch,total=epochs`.
- **A resumed run under a new PID** is the next attempt: `nodus adopt NEW_PID --job JOB`, or the
  project's stable `--external-id` (with `--external-attempt` for its own attempt id).
- **Blinded or confidential work:** `--no-log` never finds, links or reads its output (use
  `--progress-file`, not tqdm/regex); `--blind -p PROJECT` also records no command line,
  directory or git details, and only progress numbers. An empty `--log` file does *not* suppress
  logs. A project may make this the default (`nodus project show PROJECT`): then `adopt` needs
  `-p` and refuses options that record more; don't change the setting yourself.
  To look without seeing results, `nodus --progress-only ...` or `nodus blinded`. None of
  this hides anything from the account that runs the work (docs/confidentiality.md).
- **Recording an outcome** the user established: `nodus resolve JOB --as succeeded|failed --note
  '...'`. It adds an auditable event; the recorded evidence is kept.

**Catching up:** `nodus recap --json` lists what ended since the user last looked, and leaves that
mark alone (it is the user's; `--since 8h` sets the window); `nodus stats --hist outcome --by project` gives
success rates, `--hist wall|cpu|mem|eff|wait` distributions.

Accounting is sampled every 2 s from `/proc` and marked partial: short processes can be missed.
For a run that lasts days, `--sample-every 30s` costs less.
Blinded projects (`nodus blinded`) and the read-only modes are described in
[docs/observation.md](https://github.com/manuelblancovalentin/nodus/blob/main/docs/observation.md).
