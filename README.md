<img src="imgs/logo.png" alt="nodus" width="160"/>

# nodus

**A project-oriented job manager and process monitor for shared Linux servers. No root, no daemon.**

You run many long jobs on a machine you share and don't administer: parameter sweeps, training runs,
simulations, EDA tool flows. nodus runs them, keeps them alive after you log out, and keeps a durable
record you can query at any later moment:

- **What exactly ran:** command, working directory, interpreter, git commit and dirty state, captured
  automatically.
- **What it cost:** CPU time **including every subprocess and daemonized child**, kept separate from
  wall time.
- **What happened:** an evidence-based state per attempt. After a crash or a reboot nodus says `lost`
  or `running_unsupervised`. It never guesses `failed` or `succeeded`.
- **What runs next:** jobs start when a **condition** over other jobs (and time) becomes true.
  Whole graphs of jobs can be submitted as one *flow* through stdin.

> **Status: alpha (0.2.0a1), a complete rewrite.** It is incompatible with nodus 0.1.x, whose code
> remains in the history under the tag `legacy-0.1.1`. Linux only.

## Install

```bash
pip install nodus            # Python >= 3.10, no other dependencies
pip install 'nodus[tui]'     # ...plus the live monitor panel (adds Textual)
nodus doctor                 # what this machine supports, and how nodus will isolate jobs
```

## Quick start

```bash
nodus submit -n prep -- python prep.py         # name your jobs...
nodus submit -n train --after prep -- python train.py   # ...and refer to them by name
nodus run -- python quick_check.py             # submit and wait; exits with the job's exit code
nodus ls                                       # jobs, states, elapsed and CPU time
nodus show train                               # details, evidence, provenance
nodus logs -f train                            # follow output
nodus cancel train                             # stops the whole process tree, daemons included
nodus stats --by project                       # jobs, CPU-hours and wall-hours
nodus                                          # the live monitor panel (same as `nodus watch`)
```

## The monitor panel

Run `nodus` with no arguments in a terminal, or `nodus watch` (`-p PROJECT` to show one project,
`-a` to start with active jobs only). It works over SSH and inside tmux.

- **Jobs table (top).** A tree: projects, then scopes, then jobs, newest first. Flows contain their
  tasks, and a job that waits on another sits under it. Each row has its state, runtime, live CPU%,
  memory and CPU time; projects, scopes and flows show totals and state counts.
- **Details (bottom left).** Command, working directory, PID, attempt and tier, git commit, tags,
  live CPU and memory, and the job's condition with each part marked as met or not.
- **Right-hand tabs.** `l` the live log with line numbers (`f` pauses following), `p` the job's
  process tree with per-process CPU and memory, `g` the dependency graph.

| Key | Action |
|---|---|
| `↑` `↓`, `enter`/`space` | move, fold or unfold a branch (`+`/`-`: all) |
| `k` | cancel the job, flow, or every active job under a project or scope (asks first) |
| `r` | rerun the selected finished job |
| `d` | archive finished jobs (asks first; hidden, not deleted: `nodus archive --undo JOB`) |
| `a` | active jobs only / all jobs |
| `/`, `esc` | filter by id, name, command, project or state; clear |
| `t` | refresh and run admission now |
| `q` | quit |

## Referring to jobs

Every command, condition and flow file accepts any of these forms:

| Reference | Means |
|---|---|
| `12` | job 12 (scripts get the bare id: `A=$(nodus submit -- ./step1.sh)`) |
| `prep` | the latest job named `prep` in the current project (`-p`, `$NODUS_PROJECT`, or the git repo's name) and scope |
| `wsbmr::prep` | the latest `prep` in project `wsbmr` |
| `wsbmr::sweep::prep` | the same, inside scope `sweep` of that project. Scopes (`--scope`) are namespaces and can nest. |
| `sweep/train` | task `train` of the latest flow named `sweep` (a matrix group means all of its members) |
| `wsbmr::sweep/train` | the same, in another project |

A name is bound to a job id when you submit, so a typo fails immediately, with a hint if the name
exists in another project. A bare name looks in the current scope first, then in each enclosing
scope. Names can't consist only of digits, because they would read as ids.

## Conditions: jobs that start on logic

`--when` takes a boolean expression over other jobs' outcomes and over time:

```bash
nodus submit --when 'ok(train) && (failed(check) || done(wsbmr::baseline))' -- python report.py
nodus submit --when 'ok(run_a) ^ ok(run_b)'  -- ./exactly_one_worked.sh      # xor
nodus submit --when 'started(train)'         -- python monitor.py           # run alongside train
nodus submit --when '!ok(train)'             -- ./cleanup.sh                # only if train did not succeed
nodus submit --when 'ok(prep) && after("02:00")' -- python heavy.py         # and not before 2 am
```

| Atom | True when | False when |
|---|---|---|
| `ok(job)` | the job succeeded | it ended any other way |
| `failed(job)` | it ended without success | it succeeded |
| `done(job)` | it ended, either way | never |
| `started(job)` | it was launched | it ended without ever launching |
| `after("T")` | from time T on | never |
| `before("T")` | until time T | from T on |

Operators: `!`, `&&`, `^` (xor), `||`, in that order of precedence, plus parentheses.
`not`, `and`, `xor` and `or` also work. `--after JOB` is shorthand for `ok(JOB)`,
`--after-any JOB` for `done(JOB)` and `--after-fail JOB` for `failed(JOB)`. Repeated options are
ANDed.

Evaluation uses three-valued logic: each atom is true, false, or not decided yet.
- `ok(a) || ok(b)` starts the job as soon as either succeeds.
- `ok(a) && ok(b)` gives up as soon as either fails.

A job whose condition can no longer become true ends as:
- **`dependency_failed`** when something it needed (`ok(x)`) did not succeed. This propagates down a
  chain in one step.
- **`skipped`** when its branch simply wasn't taken.

Unknown jobs are rejected at submit time.

## Flows: a whole graph as one job

Describe every task once, in TOML or JSON, and pipe it in:

```bash
nodus submit < sweep.toml
python make_sweep.py | nodus submit       # generate flows programmatically
```

```toml
name = "sweep-v3"
max_parallel = 8                 # at most 8 tasks of this flow at once

[defaults]                       # applied to every task
time_limit = "2h"
tags = ["sweep"]

[[task]]
name = "prep"
cmd = ["python", "prep.py"]      # a list runs directly; a string runs through /bin/sh

[[task]]
name = "train"
cmd = "python train.py --lr {lr} --seed {seed}"
matrix = { lr = [0.1, 0.01], seed = [1, 2, 3] }   # 6 tasks: train[lr=0.1,seed=1], ...
after = ["prep"]

[[task]]
name = "report"
cmd = ["python", "report.py"]
when = "done(train) && !failed(prep)"   # a name that expands to several tasks means all of them

[[task]]
name = "alert"
cmd = "notify-send 'sweep failed'"
when = "failed(train) || failed(report)"
```

The flow gets one id:
- `nodus wait`, `nodus cancel` and `nodus ls` treat it as a single job.
- `nodus tree <id>` draws it.

Before anything starts, nodus rejects cycles, unknown names, duplicate names and unknown fields.

```text
$ nodus tree 1
flow 1 sweep-v3  succeeded  (10 tasks: 1 skipped, 9 succeeded)
✓ 2 prep  succeeded  4s
├─ ✓ 3 train[lr=0.1,seed=1]  succeeded  41m02s
├─ ...
└─ ✓ 8 train[lr=0.01,seed=3]  succeeded  39m40s
   └─ [done] ✓ 9 report  succeeded  12s
         when: (done(3)✓ && ... && done(8)✓) && !failed(2)✗
      └─ [failed] ↷ 10 alert  skipped
```

## How it works (short version)

**There is no daemon.** Every job gets its own small supervisor process, the *shim*:
- It starts the job in its own session and reaps every descendant, because it is a child subreaper.
- It forwards stop signals and enforces time limits.
- It writes `shim.json` and `exit.json` atomically into the job's directory.

When a job ends, the shim triggers a short *tick* that starts whatever has become ready. Every
`nodus` command also ticks, as a safety net.

nodus picks one of two **isolation tiers** (`nodus doctor` tells you which):

| | Tier A: `systemd` | Tier B: `detached` |
|---|---|---|
| Used when | cgroup v2 and a systemd user manager are available (most modern distros) | otherwise |
| Each job runs in | its own `systemd-run --user` unit | a detached supervisor |
| Containment | the cgroup: nothing escapes, not even `setsid` daemons | everything re-parented to the shim while it lives |
| CPU accounting | exact, from the cgroup | children that were waited for (rusage) |
| Survives logout | with linger enabled | unless `KillUserProcesses=yes` |

Files are the source of truth. Each job lives in `~/.local/state/nodus/jobs/<id>/`:
- `spec.json`;
- `events.jsonl`;
- `attempts/<n>/`, with the records and `output.log`.

The SQLite index can be rebuilt at any time with `nodus reindex`.

- **Secrets:** the environment reaches the job through a 0600 file that is deleted the moment the job
  starts. The ledger keeps values only for an allow-list of reproducibility variables (`PATH`,
  `VIRTUAL_ENV`, `CUDA_VISIBLE_DEVICES`, …), and only names for the rest.
- **Safety:** nodus only signals its own jobs' cgroups, or processes verified through a pidfd against
  their recorded start time. A recycled PID is never signalled.

See [docs/design.md](docs/design.md) for the state machine, records and recovery rules.

## Exit codes

`nodus run` and `nodus wait` exit with the job's own code for `succeeded`/`failed` (128+N if killed by
signal N). Other states have fixed codes:

| Code | State |
|---|---|
| 120 | cancelled |
| 121 | timed_out |
| 123 | dependency_failed / skipped |
| 124 | failed_to_start |
| 125 | lost |
| 126 | unknown |

## Python API

```python
import nodus
from nodus import JobManager, Project, Scope

with JobManager():                                   # the store (default ~/.local/state/nodus)
    with Project("wsbmr", tags=["v3"]):              # project + defaults for everything inside
        with Scope("sweep", time_limit="2h"):        # a namespace inside the project; scopes nest
            a = nodus.submit(["python", "prep.py"], name="prep")
            b = nodus.submit("python check.py", name="check")
            c = nodus.submit("python train.py", when=a & ~b)           # ok(prep) && !ok(check)
            d = nodus.submit("python report.py", when=c.done | b.failed)
            e = nodus.submit("python heavy.py", when=a & nodus.after("02:00"))
            sweep = nodus.flow({"name": "grid", "task": [               # same schema as flow files
                {"name": "run", "cmd": "python run.py --lr {lr}", "matrix": {"lr": [0.1, 0.01]}}]})
            result = d.wait()        # {'state': 'succeeded', 'cpu_s': ..., 'evidence': [...], ...}
```

- **Conditions** use Python's operators: `&` (and), `|` (or), `^` (xor) and `~` (not).
- **A `Job` in a condition** means "it succeeded". `job.ok`, `job.failed`, `job.done` and
  `job.started` give the other atoms.
- **Strings work too:** `when="ok(prep) && failed(other::job)"`.
- **`and`/`or`/`not` and `if job:`** raise an error instead of silently ignoring the job's state.
- **A `Job` is an `int`** (its id) with `.state`, `.wait()`, `.cancel()`, `.logs()`, `.rerun()` and
  `.children()`.
- **Looking jobs up:** `nodus.job("prep")` (or `"wsbmr::sweep::prep"`) returns one job and `nodus.jobs(state="failed")`
  returns a list.

`import nodus` is side-effect free: it sets up no logging, touches no RNG, prints nothing and is
lazily loaded.

## Roadmap

1. **Now (0.2.0a):**
   - supervisor, ledger, evidence-based states, conditions, flows;
   - CLI: `submit`, `run`, `ls`, `show`, `tree`, `logs`, `wait`, `cancel`, `rerun`, `archive`,
     `resolve`, `stats`, `doctor`;
   - the live monitor panel (`nodus watch`).
2. **Next:**
   - store-wide concurrency slots and priorities;
   - resources (GPUs, licences, FPGA boards) with time windows and per-user schedules;
   - budgets;
   - a progress protocol and campaign ETA.
3. **Then:**
   - Slurm and SSH backends.

## More documentation

- `man nodus` (installed with the package, or `man -l man/nodus.1` from a checkout);
- a [tldr page](docs/tldr/nodus.md);
- [agent skills](skills/README.md) that teach coding agents to run, chain and debug nodus jobs;
- [design notes](docs/design.md).

## License

MIT © Manuel Blanco Valentin
