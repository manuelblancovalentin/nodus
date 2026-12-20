---
name: nodus-scheduling
description: Run nodus jobs considerately on a shared Linux server — slots and priorities, queued and held jobs, named resources such as GPUs, submit options (time, CPU and memory limits, tags, dependencies), the job's environment, reporting progress from inside a job, and read-only or blinded viewing. Use with nodus-jobs when jobs wait, compete for resources, report progress, or must be watched without seeing results.
---

# Scheduling nodus jobs on a shared server

Submitting, waiting, logs and states are in the `nodus-jobs` skill. This one covers how jobs share
the machine.

## Slots and queueing

If the user has set limits (`nodus slots` shows them), a ready job may wait for a free slot: `ls`
shows it as `queued` (the state is still `waiting`), and `nodus show JOB` says why, e.g.
`waiting for 1 slot in the store pool (14/14 in use)`. That is normal, not an error.

- `nodus priority N JOB` raises a job's priority: higher starts first when slots are limited.
- Jobs that need a resource also wait for capacity and for its time window (`board window closed;
  opens 14:00`).
- `held` means a newer nodus submitted the job: this version leaves it for one that understands
  it. Don't resolve or cancel it to make it start.
- Don't change the user's slot limits or resource definitions (`nodus slots`, `nodus resource
  add/rm`) unless they ask; they affect every job in the store.

## Useful submit options

```bash
nodus submit -n train --needs gpu=2 --time-limit 2h -t sweep -- python train.py
nodus submit -n report --after train -- python report.py
```

- `--needs gpu=2`: named resources the user defined (`nodus resource` lists them). With devices,
  the job gets free ids in e.g. `CUDA_VISIBLE_DEVICES`; don't set that variable yourself.
- `-P N` (priority), `--slots N` (weight; 0 never waits), `--time-limit 2h`, `--grace 1m`,
  `--cwd DIR`, `-t TAG` (repeatable), `-s SCOPE` (namespace inside the project), `--wait`.
- Limits for the whole process tree: `--cpu-limit 40h` (CPU time; ends `timed_out`),
  `--memory-max 8G`, `--cpus 12` (a count) and `--pin-cpus 0-11` (which CPUs). Memory and
  `--cpus` need the systemd tier; `nodus doctor` lists what works. Durations may be `90min`,
  `2 hours`, `1-12:00:00`.
- `--also-log FILE`: a tool that writes its useful output to its own file (Vivado, simulators);
  read it with `nodus logs JOB --file 1`. It may not exist yet.
- `submit` warns when the program, script or `--cwd` does not exist yet; `--strict` refuses.
- Dependencies: `--after JOB`, `--after-any JOB`, `--after-fail JOB` or `--when 'COND'`. For
  conditions and whole graphs, see the `nodus-flows` skill.

## The job's environment

- A job gets the environment of the shell that submits it. Submit from the activated environment
  (venv, conda, modules), or let the job's command activate it itself.
- A rerun uses the environment of whoever reruns it, and nodus warns when it differs.
- Before promising that a job survives logout, check `nodus doctor` for linger.

## Progress

Inside a job, report progress so the user sees bars and an ETA:

```bash
nodus progress 3/10
nodus progress 0.4 --step train -m "epoch 4"
nodus progress --steps prep train eval            # declare milestones first (optional)
nodus progress --check case1 --result pass        # a named check: pass, fail, skip
echo 'train 3/10' >> "${NODUS_PROGRESS:-/dev/null}"
```

Python: `nodus.progress(3, 10, step="train")`, `nodus.track(iterable)`. Those and the `echo` line
do nothing outside nodus, so they are safe in any script. `nodus progress` exits 2 outside a job:
in a `set -e` script that may run without nodus, write `nodus progress 3/10 || true`.
`nodus show JOB` prints a job's milestones and checks; `show --json` has them under `progress`.
Report each test case as a check, so a job that failed after its cases passed says so.

Loops and services, which have no fraction: `nodus progress --state fetching`, `--cycle`,
`--gauge queue=42`, `--beat`. Submit them with `--stall-after 10m`: a silent one then shows as
`stalled` (it is never stopped for it), and others can wait on `state(J, "ready")` or `stalled(J)`.
Metrics: `--metric loss=0.2`, `--metric-spec 'loss:min,plateau=0.1%/20'`; wait on `plateau(J, "loss")`.

**How often:** at most about once a second. `nodus.progress()` and a line appended to
`$NODUS_PROGRESS` cost microseconds; `nodus progress` costs a few milliseconds (a process start).
`nodus.track()` already throttles itself.

## Looking without affecting or seeing

- `nodus --read-only ...`: no admission, no actions; changes nothing.
- `--no-logs`: never opens job output. `--progress-only`: also hides commands, directories,
  evidence, paths and progress messages, in every view.
- `nodus blinded -p PROJECT`: an allowlist view (opaque ids, liveness, times, numbers) for a
  blinded audience.

These change what is shown, not what is stored, and hide nothing from the account that runs the
work. To keep a process's command and output out of the store, adopt it with `--blind` (see
`nodus-observe`).
