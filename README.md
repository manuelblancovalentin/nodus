<p align="center">
  <img src="https://raw.githubusercontent.com/manuelblancovalentin/nodus/main/docs/imgs/logo.png" alt="nodus" width="140"/>
</p>

<h1 align="center">nodus</h1>

<p align="center">
  <b>A job manager and live process monitor for shared Linux servers.</b><br/>
  No root. No daemon. Every job supervised, accounted for and remembered.<br/>
  <a href="https://www.blancovalentin.me/nodus/">www.blancovalentin.me/nodus</a>
</p>

<p align="center">
  <a href="https://pypi.org/project/nodus/"><img src="https://img.shields.io/pypi/v/nodus" alt="PyPI"/></a>
  <a href="https://github.com/manuelblancovalentin/nodus/actions/workflows/ci.yml"><img src="https://github.com/manuelblancovalentin/nodus/actions/workflows/ci.yml/badge.svg" alt="CI"/></a>
  <img src="https://img.shields.io/badge/python-3.10%2B-blue" alt="Python 3.10+"/>
  <img src="https://img.shields.io/badge/license-MIT-green" alt="MIT"/>
  <a href="https://doi.org/10.5281/zenodo.25075852"><img src="https://zenodo.org/badge/DOI/10.5281/zenodo.25075852.svg" alt="DOI"/></a>
</p>

<p align="center">
  <img src="https://raw.githubusercontent.com/manuelblancovalentin/nodus/main/docs/imgs/demo-watch.gif" alt="The nodus monitor panel: a live tree of projects, flows and jobs with CPU and memory, streaming logs, process trees and dependency graphs" width="100%"/>
</p>

You run many long jobs on a machine you share and don't administer: parameter sweeps, training runs,
simulations, EDA tool flows. nodus runs them, keeps them alive after you log out, shows them live,
and keeps a durable record you can query at any later moment:

- **What exactly ran:** command, working directory, interpreter, git commit and dirty state, captured
  automatically.
- **What it cost:** CPU time **including every subprocess and daemonized child**, kept separate from
  wall time.
- **What happened:** an evidence-based state per attempt. After a crash or a reboot nodus says `lost`
  or `running_unsupervised`. It never guesses `failed` or `succeeded`.
- **What runs next:** jobs start when a **condition** over other jobs (and time) becomes true, in
  **priority** order, within the **slots** you allow. Whole graphs of jobs can be piped in as one
  *flow*.

> **Status: first stable release (0.2.0), a complete rewrite.** It is incompatible with nodus 0.1.x, whose code
> remains in the history under the tag `legacy-0.1.1`. Linux only.

**Contents:** [Install](#install) · [Quick start](#quick-start) · [The monitor panel](#the-monitor-panel) ·
[Referring to jobs](#referring-to-jobs) · [Conditions](#conditions-jobs-that-start-on-logic) ·
[Flows](#flows-a-whole-graph-as-one-job) · [Slots and priorities](#slots-and-priorities) ·
[Resources and time windows](#resources-gpus-licences-boards-and-time-windows) ·
[Progress](#progress-and-milestones) · [Reruns](#reruns-and-accounting) ·
[Read-only and blinded monitoring](#read-only-and-blinded-monitoring) ·
[Python API](#python-api) · [How it works](#how-it-works-short-version) · [Exit codes](#exit-codes)

## Install

Linux, Python >= 3.10. One install gives the CLI, the Python API and the monitor panel.

```bash
pipx install "nodus==0.2.0"      # the nodus command, in its own environment (recommended)
uv tool install "nodus==0.2.0"   # the same, with uv
pip install "nodus==0.2.0"       # to `import nodus` from a project's virtual environment
nodus --version                    # nodus 0.2.0
nodus doctor                       # isolation tier, linger, store
```

> **0.2.0 replaces the unrelated legacy 0.1.x** that `pip install nodus` used to give. A plain
> `pip install nodus` (or `pipx`/`uv tool install nodus`) now installs this version too; naming it,
> as above, keeps an install reproducible. An environment whose scripts still use the legacy
> 0.1.x must pin `nodus==0.1.1` (see
> [legacy 0.1.x](https://github.com/manuelblancovalentin/nodus/blob/main/docs/install.md#legacy-nodus-01x)).

To try unreleased work instead, install a commit from `main` by its full hash:
`pipx install "git+https://github.com/manuelblancovalentin/nodus@<COMMIT>"`.

**For every user of a machine:** `sudo pipx install --global "nodus==0.2.0"` (pipx 1.5 or
newer). Users share the read-only install, and each keeps a private store. Managed servers can
install versions side by side, with every dependency locked by hash, and switch the default
deliberately ([docs/deploy.md](https://github.com/manuelblancovalentin/nodus/blob/main/docs/deploy.md)).
See [docs/install.md](https://github.com/manuelblancovalentin/nodus/blob/main/docs/install.md#three-installation-profiles)
for the three profiles.

Jobs run with the environment and the `python` of the shell that submits them, not with nodus'
own interpreter, so a pipx install works with any conda env or venv.

**Before upgrading,** let running and waiting jobs finish, back up the store, and install the new
version next to the old one. [docs/install.md](https://github.com/manuelblancovalentin/nodus/blob/main/docs/install.md) covers:
- durable install locations;
- upgrading and rolling back with a store backup;
- compatibility checks;
- telling this nodus from legacy 0.1.x.

## Quick start

<p align="center">
  <img src="https://raw.githubusercontent.com/manuelblancovalentin/nodus/main/docs/imgs/demo-cli.gif" alt="Submitting named jobs with dependencies and conditions, piping in a sweep, listing, drawing the tree and reading logs" width="85%"/>
</p>

```bash
nodus doctor                                            # your isolation tier; do jobs survive logout?
loginctl enable-linger                                  # if doctor says linger is off (on a server)
nodus submit -n prep -- python prep.py                  # name your jobs...
nodus submit -n train --after prep -- python train.py   # ...and refer to them by name
nodus submit --when 'ok(train) || failed(prep)' -- python report.py
nodus submit < sweep.toml                               # a whole graph, piped in
nodus run -- python quick_check.py      # submit and wait; exits with the job's exit code
nodus ls                                # jobs, states, elapsed and CPU time
nodus tree sweep                        # the dependency graph
nodus show train                        # details, evidence, provenance
nodus logs -f train                     # follow output
nodus submit -n build --also-log out/vivado.log -- vivado -mode batch -source run.tcl
nodus logs build --file 1               # the tool's own log
nodus cancel train                      # stops the whole process tree, daemons included
nodus slots 8                           # at most 8 jobs at once; the rest queue by priority
nodus submit --needs gpu=2 -- python train.py   # gets 2 free GPUs in CUDA_VISIBLE_DEVICES
nodus stats --by project                # jobs, attempts, CPU-hours and wall-hours (all attempts and latest)
nodus                                   # the live monitor panel (same as `nodus watch`)
```

## The monitor panel

Run `nodus` with no arguments in a terminal, or `nodus watch` (`-p PROJECT` to show one project,
`-a` to start with active jobs only). It works over SSH and inside tmux.

<p align="center">
  <img src="https://raw.githubusercontent.com/manuelblancovalentin/nodus/main/docs/imgs/watch.png" alt="The monitor panel" width="100%"/>
</p>

- **Jobs table (top).** A tree: projects, then scopes, then jobs, newest first. Flows contain their
  tasks, and a job that waits on another sits under it. Each row has its state (`queued` when it is
  ready but waiting for a slot), priority, a progress bar with its ETA (for jobs that
  [report progress](#progress-and-milestones), and for every flow), runtime, live CPU%, memory and
  CPU time. Projects, scopes
  and flows show totals and state counts; the header shows slot usage. `v` switches to a flat
  list: one row per job, named by its full reference (`@vision/v2/synthesis/train`). Click a column
  header to sort by it, again to reverse (`s` and `S` from the keyboard, `o` for the default order).
  In the tree, rows are sorted within each group, and a project or scope by its jobs' totals (CPU%,
  memory and CPU time add up; the newest id and start time count). Empty values go last.
- **Details (bottom left).** Progress with one bar per milestone (a flow: one per task), command, working directory, PID, attempt and tier, git commit, tags,
  live CPU and memory, why a job is queued, and its condition with each part marked as met or not.
- **Right-hand tabs.** `l` the live log with line numbers (`f` pauses following), `p` the process
  tree with per-process CPU and memory (for a flow: all its running tasks), `g` the dependency graph.
- **Pane sizes.** Drag the bar under the jobs table, or the one between Details and the tabs, with
  the mouse; or use `K`/`J` and `H`/`L` where the terminal sends no mouse events. `=` restores the
  default sizes. Sizes, sort and view last until the panel closes.

| Key | Action |
|---|---|
| `↑` `↓`, `enter`/`space` | move, fold or unfold a branch (`+`/`-`: all) |
| `l` `p` `g` | log, processes, graph |
| `k` | cancel the job, flow, or every active job under a project or scope (asks first) |
| `r` | rerun the selected finished job (it waits for admission like a new job) |
| `]` `[` | raise or lower the priority of a waiting job (or a flow's waiting tasks) |
| `d` | archive finished jobs (asks first; hidden, not deleted: `nodus archive --undo JOB`) |
| `a` | active jobs only / all jobs |
| `v` | tree / flat list (one row per job, full reference) |
| click a header, `s` `S`, `o` | sort by a column, reverse; default order |
| drag a bar, `K` `J`, `H` `L`, `=` | resize the jobs table, the details pane; default sizes |
| `/`, `esc` | filter by id, name, command, project or state; clear |
| `t` | refresh and run admission now |
| `q` | quit |

## Referring to jobs

References are paths, like files: a project holds scopes (`--scope`, which nest like folders),
scopes hold jobs, and flows hold tasks. Every command, condition and flow file accepts:

| Reference | Means |
|---|---|
| `12` | job 12 (scripts get the bare id: `A=$(nodus submit -- ./step1.sh)`) |
| `prep` | the latest job named `prep` here: in the current project (`-p`, `$NODUS_PROJECT`, or the git repo's name) and scope |
| `sweep/prep` | relative: `prep` in scope `sweep`, or task `prep` of a flow named `sweep` |
| `@vision/sweep/prep` | absolute: `@` starts at the root of project `vision` |
| `grid/train` | a matrix task means all of its runs… |
| `grid/train:0` | …and `:` picks one: by position (from 0) |
| `grid/train:lr=0.1` | or by its matrix values (any of them, comma-separated) |

Relative references look in the current scope first, then in each enclosing one. A name is bound to
a job id when you submit, so a typo fails immediately, with a hint if the name exists elsewhere
(`there is one at @vision/prep`). `nodus show` prints a job's full path. Names can't consist only
of digits, which would read as ids, or contain `/`, `:` or `@`. The 0.2.0a0 form
`project::scope::name` is still read for now.

## Conditions: jobs that start on logic

`--when` takes a boolean expression over other jobs' outcomes and over time:

```bash
nodus submit --when 'ok(train) && (failed(check) || done(@vision/baseline))' -- python report.py
nodus submit --when 'ok(run_a) ^ ok(run_b)'  -- ./exactly_one_worked.sh      # xor
nodus submit --when 'started(train)'         -- python monitor.py           # run alongside train
nodus submit --when '!ok(train)'             -- ./cleanup.sh                # only if train did not succeed
nodus submit --when 'ok(prep) && after("02:00")' -- python heavy.py         # and not before 2 am
nodus submit --when 'after("2026-12-18 16:30") || delay(ok(a) && ok(b), "1m")' -- ./evaluate.sh
```

The last one starts at 16:30, or one minute after both `a` and `b` succeed, whichever comes first.

| Atom | True when | False when |
|---|---|---|
| `ok(job)` | the job succeeded | it ended any other way |
| `failed(job)` | it ended without success | it succeeded |
| `done(job)` | it ended, either way | never |
| `started(job)` | it was launched | it ended without ever launching |
| `cancelled(job)` | it was cancelled | it ended any other way |
| `check(job, "name")` | the job recorded that named check as passed (`nodus progress --check name --result pass`) | the check failed, or the job ended without it |
| `exists("/abs/path")` | a regular file is there (never read) | never: absence is not evidence |
| `after("T")` | from time T on | never |
| `before("T")` | until time T | from T on |
| `delay(E, "D")` | once E has been true for D (`90s`, `5m`, `1h30m`, `2 days`) | when E is false |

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

**Delays** wait without occupying a slot or a sleeping job: nodus wakes itself at the deadline
(through a systemd timer, or at the next nodus command without systemd). Each delay keeps its own
clock, recorded in the job's events, so a restart continues the countdown. Delays combine like any
other term: under `&&` the last one to finish decides, under `||` the first. If E stops being
true before D has passed (a dependency that is rerun, for example), the clock starts again.
`nodus show` prints the time left and, once the job starts, which part of the condition started it.

**Evidence.** A process that exits doesn't always mean the work is complete. `check()` waits for
a job to certify a named check; `exists()` waits for a completion marker written by anything,
which should be published atomically (write it elsewhere, then rename). nodus never reads the
marker, looks again every minute while a job waits on one, and hides its path in
`--progress-only` and blinded views. For example, to evaluate one minute after both runs certify,
or at a fixed cutoff:

```bash
nodus submit --when 'after("2026-12-18 16:30") || delay(exists("/data/run-A/VERIFIED") && exists("/data/run-B/VERIFIED"), "1m")' -- ./evaluate.sh
```

`nodus cancel --dependents JOB` also cancels every job not yet started whose condition names JOB,
down the chain.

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

**A flow's state** comes from its tasks, by the first rule that applies: some task active →
`running` (or `waiting`); some task `unknown` → `unknown`; the flow was cancelled and some task
did not succeed → `cancelled`; some task failed, timed out, failed to start, was lost, or is
`dependency_failed` (it could not run because a job it required did not succeed, inside or outside
the flow) → `failed`; some task cancelled on its own → `cancelled`; otherwise (every task
succeeded or was `skipped`, a branch deliberately not taken) → `succeeded`. So `--after FLOW` only
runs when every required step really ran.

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

## Slots and priorities

By default every job starts as soon as its condition holds. To keep a shared machine usable, cap
how many run at once, for the whole store or per project:

```bash
nodus slots 14                 # at most 14 jobs at once (store-wide)
nodus slots 4 -p vision         # and at most 4 of project vision
nodus slots                    # pools, limits, slots in use, jobs queued
nodus slots off -p vision       # remove a limit
```

```text
POOL                       LIMIT   IN USE   QUEUED
store                         14       14        6
project vision                  4        4        3
```

- **Priority** (`-P N`, default 0) decides which ready job starts next: higher first, then the
  oldest. Change it while the job waits with `nodus priority N JOB...` (or `]`/`[` in the panel).
- **Weight** (`--slots N`, default 1) is how many slots a job takes, e.g. `--slots 4` for a job
  that uses four cores. `--slots 0` jobs never wait for a slot.
- **No starvation:** once a job doesn't fit, lower-priority jobs can't overtake it in that pool,
  so a wide job is never starved by a stream of narrow ones.
- **No preemption:** limits only gate admission. Lowering a limit never stops running jobs.
- A job that is ready but held back shows as **`queued`**, with the reason in `nodus show` and the
  panel (`waiting for 1 slot in the store pool (14/14 in use)`).
- In flows, `priority` and `slots` are task fields (or `[defaults]`); `nodus submit -P 5 < flow.toml`
  gives every task that priority. A flow's `max_parallel` still applies on top.

## Resources: GPUs, licences, boards, and time windows

Define what your jobs compete for, then ask for it with `--needs`. Resources belong to your own
store: the counts cover your jobs only, not other users' on the same machine (sharing them between
users is future work).

```bash
nodus resource add gpu --devices 0,1,2,3 --env CUDA_VISIBLE_DEVICES   # 4 GPUs, handed out by id
nodus resource add vivado 2                                           # 2 licence seats
nodus resource add zcu104 1 --window 'MO-FR 14:00-18:00' --window 'daily 22:00-06:00' --on-close stop

nodus submit --needs gpu=2 -- python train.py          # CUDA_VISIBLE_DEVICES=2,3 (two free ones)
nodus submit --needs vivado -n synth -- vivado -mode batch -source synth.tcl
nodus submit --needs zcu104 --time-limit 45m --within-window -- ./program_and_test.sh
nodus resource                                         # capacity, in use, queued, windows
```

```text
NAME             CAPACITY  IN USE  QUEUED  NOW                             DETAILS
gpu                     4       4       2  available                       devices 0,1,2,3 (in use: 0,1,2,3)  -> $CUDA_VISIBLE_DEVICES
vivado                  2       1       0  available
zcu104                  1       0       1  closed; opens 14:00             windows: MO-FR 14:00-18:00; daily 22:00-06:00 (on close: stop)
```

- **Capacity** is how many units can be in use at once. A job starts only when every resource it
  needs has room, in the same priority order (and with the same no-starvation rule) as slots.
- **Devices:** with `--devices`, each job gets specific free ids. They are passed in the variable you
  name (`--env CUDA_VISIBLE_DEVICES`) and always in `NODUS_RESOURCE_<NAME>`, recorded with the
  attempt (`nodus show`), and never given to two running jobs at once.
- **Time windows** (`--window`, repeatable; their union counts): `MO-FR 14:00-18:00`,
  `daily 22:00-06:00` (overnight), `SA,SU` (whole days), or a booking such as
  `2026-12-24T08:00..2026-12-24T12:00`. Outside its windows a resource is unavailable: jobs wait,
  `queued` with `zcu104 window closed; opens 14:00`, and start on their own when it opens.
- **`--within-window`** (with `--time-limit`) only starts a job if it can finish before the window
  closes; otherwise it waits for one that is long enough.
- **When a window closes** on a running job, `--on-close warn` (default) records it in the job's
  evidence; `--on-close stop` stops the job (state `cancelled`, termination `stopped_by_policy`,
  exit code 122).
- In flows, `needs` (`{ gpu = 1 }`) and `within_window` are task fields. A rerun waits for its
  resources like a new job, and gets an allocation of its own.
- Resources are per store, so per user. Sharing a physical board between several users needs a
  shared calendar; that comes later.

## Progress and milestones

A job reports its own progress by appending lines to the file in `$NODUS_PROGRESS`, which every
attempt gets. nodus only reads it; nothing is sent anywhere, and outside nodus the Python
helpers do nothing, so the same script runs either way. `nodus progress` exits 2 outside a job
(use `|| true` in a `set -e` script that may run without nodus). Written by hand from a shell, use
`"${NODUS_PROGRESS:-/dev/null}"`: outside nodus the variable is unset, and a bare
`>> "$NODUS_PROGRESS"` would fail (and stop a `set -e` script).

```bash
nodus progress 0.42                         # a fraction
nodus progress 3/10                         # counts
nodus progress --steps prep train eval      # declare milestones up front (optional)
nodus progress 5/20 --step train -m "epoch 5"
nodus progress --check case3 --result fail -m "timing"   # a named check and its result
echo 'train 6/20' >> "${NODUS_PROGRESS:-/dev/null}"   # the same, without nodus in the job
```

```python
import nodus

nodus.steps("load", "train", "evaluate")             # or with weights: nodus.steps(load=1, train=5)
nodus.progress(1.0, step="load")
for batch in nodus.track(loader, step="train"):      # like tqdm: reports i/total every 0.5 s
    ...
nodus.progress(2, 3, step="evaluate", message="val set")
nodus.check("val_loss_below_0.3", loss < 0.3)        # a named check: True/False, or "pass"/"fail"/"skip"
```

- **One model, with or without milestones.** A job that never names a milestone has a single,
  unnamed one; naming them just adds more. A line without a step updates the current milestone.
- **Moving on** to another milestone closes the current one. It then counts as complete; if it
  stopped short of its total, its bar keeps what it reported and says "moved on".
- **Overall progress** is the weighted mean of the milestones (weights default to 1; declared
  milestones not started yet count as 0). The ETA is linear in overall progress since the job
  started, and shown once the job is 2 % done and has run a minute.
- **Named checks** (test cases, tool runs) record a result, not progress: `nodus show` and the
  panel list them beside the job's state, so "failed, but all five cases passed" is visible
  without the logs. The same name again replaces its result.
- **Flows** need nothing: their bar counts their tasks (finished ones as complete, running ones by
  their own progress, skipped ones not at all), and the details show one bar per task.
- **How often:** report at most about once a second. `nodus progress` costs a few milliseconds of
  CPU per call (a Python start); `nodus.progress()` inside a Python job and a line appended to
  `$NODUS_PROGRESS` cost microseconds. One-shot views (`ls`, `show`) re-read the whole file, so a
  job that appends many lines a second makes them slower; `nodus.track()` already throttles.
- **Where it shows:** the panel (a bar per row, and one bar per milestone in the details),
  `nodus ls` (a `PROGRESS` column when any job reports) and `nodus show`. `show --json` and
  `ls --json` carry a `progress` record for scripts: `fraction`, `phase`, `done`, `total`,
  `message`, `updated_at`, `eta_s`, `milestones` and `checks`. From outside a job,
  `nodus progress 0.5 --job JOB` reports for that job.
- **The file format:** one JSON object per line (`{"step": "train", "done": 3, "total": 10,
  "message": "...", "weight": 2}`, `{"progress": 0.42}`, `{"steps": [...]}`), or the text forms
  `0.42`, `42%`, `3/10`, `train 3/10`. Lines nodus can't read are skipped. Each job also gets
  `$NODUS_JOB` and `$NODUS_ATTEMPT`.

## Limits: CPU time, memory and CPUs

```bash
nodus submit --cpu-limit 40h   -- ./campaign.sh   # 40 core-hours for the whole process tree
nodus submit --memory-max 8G   -- ./sim           # the whole tree, swap included
nodus submit --cpus 12         -- ./sweep.sh      # at most 12 CPUs' worth at any moment
nodus submit --pin-cpus 0-11   -- ./build.sh      # only these CPUs, for everything it starts
```

- **`--cpu-limit`** counts the CPU time of every process the job starts, which is how budgets in
  core-hours are counted. It ends the job `timed_out`, with "CPU-time limit 40h reached" in its
  evidence. It works in both tiers; without systemd the figure is summed from `/proc`.
- **`--memory-max`** and **`--cpus`** are enforced by the kernel through the job's systemd unit, so
  they need the systemd tier (`nodus doctor` says which limits work on your server). A job killed
  by its memory limit ends `failed`, and its evidence says so.
- Values are written as people write them: durations `90min`, `2 hours`, `1.5h`, `1-12:00:00`;
  sizes `8G`, `512M`, `1.5T`, `50%` (multiples of 1024). The maximum for `--cpus` and
  `--pin-cpus` is whatever CPUs the machine lets you use.
- Limits are not reservations: two jobs may be pinned to the same CPUs. To share CPUs between
  jobs, use slots or a named resource.
- `nodus show` prints them with what the job used (`limits  cpu 12.40 h of 40h00m  memory 8 GiB
  (peak 6.1 GiB)`); `show --json` has `status.limits`. Reruns keep them; flows take `cpu_limit`,
  `memory_max`, `cpus` and `pin_cpus`.

## Reruns and accounting

`nodus rerun JOB` asks for a new attempt of a finished job. Attempts are numbered and kept; nothing
is overwritten.
- **It goes through admission like a new job:** slot pools, priority, the flow's `max_parallel`,
  named resources, and the job's own condition. Until admitted it shows as `waiting`;
  `nodus cancel` withdraws the request (the job goes back to what its last attempt was).
- **Its condition is checked now.** If it can no longer hold (a job it needs failed, a branch was
  not taken: typical of `dependency_failed` and `skipped` jobs), the rerun is refused with the
  reason. Rerun the dependency first, or pass `--ignore-condition` (recorded in the job's events).
  If it is not decided yet, the rerun waits for it.
- **`unknown` jobs cannot be rerun.** `unknown` means nodus cannot tell whether the last attempt is
  still running, so a rerun could run the work twice. Find out, record it with
  `nodus resolve JOB --as failed --note "..."` (or `succeeded`), then rerun.
- **Environment:** a rerun runs with the environment of whoever asks for it, not the original
  submission's, which is deleted as soon as a job starts (it may hold secrets). nodus records who
  asked, from where, which reproducibility variables differ from the submission (`PATH`,
  `VIRTUAL_ENV`, `CONDA_PREFIX`, `CUDA_VISIBLE_DEVICES`...) and which variable names were added or
  removed; `nodus show` prints it, and each attempt records whether it ran with the submission's
  or the requester's environment.

**Accounting** keeps every attempt. `nodus show` lists each attempt's CPU and wall time and the
total over all attempts; `nodus stats` (by project, flow, tag, day, state or name) gives both the
cumulative hours (`CPU-H`, `WALL-H`: every attempt) and the latest-attempt hours. Flows are counted
through their tasks, never twice.

## Observing processes nodus did not start

Work started outside nodus (a `nohup python train.py &` from last week) can be **observed**: it
shows up next to your jobs with its progress and resource use, and nodus never acts on it.

```bash
nodus adopt --scan                      # your background processes nodus does not know
nodus adopt 4242 -n train -p vision --completion-file runs/a/done.json --progress-from tqdm
nodus observations                      # list them
nodus unobserve @vision/train           # forget the watch; the process is not touched
```

- **Passive.** nodus never signals, cancels, restarts, retries or limits an observed process.
  Nothing can depend on it, and registering it starts nothing.
- **Outcomes need evidence.** A process ending only ends the observation (`unknown`). Completion,
  failure or a checkpoint stop come from the owning system's completion record.
- **Resumed runs** under a new PID are new attempts of the same job, by `--job` or by the
  project's own `--external-id`.

[docs/observation.md](https://github.com/manuelblancovalentin/nodus/blob/main/docs/observation.md)
gives the full semantics, and
[docs/notifications.md](https://github.com/manuelblancovalentin/nodus/blob/main/docs/notifications.md)
covers the opt-in local notifications (`nodus notify`).

## Read-only and blinded monitoring

Ordinary inspection (`ls`, `show`, `tree`, `stats`, `wait`, the panel) also runs admission, so it
keeps jobs moving. For inspection that cannot affect execution:

```bash
nodus --read-only watch          # or NODUS_READ_ONLY=1: nothing is admitted, launched, stopped or changed
nodus --no-logs watch            # or NODUS_NO_LOGS=1: no job's output is ever opened
nodus --progress-only watch      # both, and progress messages hidden: bars, counts and milestone names only
```

- **Read-only** refuses `submit`, `cancel`, `rerun`, `priority`, `archive`, `resolve`, `tick`, and
  slot or resource changes (exit code 2); the panel's action keys do nothing. States are still
  computed from the records and from `/proc`, which is read-only too. The SQLite index (a cache
  rebuilt from the files) is still updated.
- **No logs** is for blinded experiments: `nodus logs` refuses, and the panel's log tab never
  opens the file, including on its automatic refreshes. States, exit codes and evidence are still
  shown.
- **Progress only** also hides, in every view (text, JSON, the panel), the fields that can carry a
  result: progress messages, commands and their arguments, working directories, git details,
  environments, evidence lines and log or completion paths. It still shows names, tags, states,
  exit codes, timings, progress numbers and resource usage, and the store still holds everything.
- Both read-only modes also refuse writing progress (`nodus progress`, `nodus.progress()`,
  `steps()`, `track()`), so a monitor started with them cannot append records by mistake.

### Keeping it out of the store

The modes above change what is **shown**. For an observed process, two options change what is
**recorded**: `nodus adopt PID --no-log` never finds, links or reads its output, and
`nodus adopt PID --blind -p PROJECT` also records no command line, directory or git details, and
only numbers from its progress. So that nobody has to remember the flag, a project can make it the
default: `nodus project set trial --observe blind` makes every `adopt -p trial` blind, refuses
options that would record more, and refuses adopting into it without `-p`. None of this hides
anything from the account that runs the work:
see [docs/confidentiality.md](https://github.com/manuelblancovalentin/nodus/blob/main/docs/confidentiality.md)
for the threat model and exactly what each mode covers.

### The blinded view

For a blinded audience, use `nodus blinded -p PROJECT` instead. It is an allowlist view: opaque
ids, `not started`/`alive`/`not alive`, timestamps, numeric progress and resource use. It reads
only allowlisted files and changes nothing. See
[docs/observation.md](https://github.com/manuelblancovalentin/nodus/blob/main/docs/observation.md#the-blinded-view).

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
| Survives logout | only with linger enabled (`loginctl enable-linger`) | with linger, or `KillUserProcesses=no` |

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

See [docs/design.md](https://github.com/manuelblancovalentin/nodus/blob/main/docs/design.md) for the state machine, records and recovery rules.

## Exit codes

`nodus run` and `nodus wait` exit with the job's own code for `succeeded`/`failed` (128+N if killed by
signal N). Other states have fixed codes:

| Code | State |
|---|---|
| 120 | cancelled |
| 121 | timed_out |
| 122 | stopped by policy (a resource window closed with `--on-close stop`) |
| 123 | dependency_failed / skipped |
| 124 | failed_to_start |
| 125 | lost |
| 126 | unknown |

## Python API

```python
import nodus
from nodus import JobManager, Project, Scope

with JobManager():                                   # the store (default ~/.local/state/nodus)
    with Project("vision", tags=["v3"]):              # project + defaults for everything inside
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
- **Strings work too:** `when="ok(prep) && failed(@other/job)"`.
- **`and`/`or`/`not` and `if job:`** raise an error instead of silently ignoring the job's state.
- **A `Job` is an `int`** (its id) with `.state`, `.wait()`, `.cancel()`, `.logs()`, `.rerun()` and
  `.children()`.
- **Resources:** `nodus.add_resource("gpu", devices=[0, 1], env="CUDA_VISIBLE_DEVICES")`,
  `nodus.resources()`; `submit(..., needs={"gpu": 1}, within_window=True)`; `job.alloc` gives the
  devices a job got.
- **Slots and priorities:** `nodus.set_slots(14)`, `nodus.set_slots(4, project="vision")`,
  `nodus.slots()`; `submit(..., priority=5, slots=2)` (also as context defaults);
  `job.set_priority(9)` and `job.queue` (why it is waiting).
- **Progress (inside a job):** `nodus.progress(0.4)`, `nodus.progress(3, 10, step="train")`,
  `nodus.steps("prep", "train")`, `for x in nodus.track(items, step="train")`.
- **Looking jobs up:** `nodus.job("prep")` (or `"@vision/sweep/prep"`; `job.ref` gives a job's path) returns one job and `nodus.jobs(state="failed")`
  returns a list.

`import nodus` is side-effect free: it sets up no logging, touches no RNG, prints nothing and is
lazily loaded.

## Roadmap

1. **Now (0.2.0a):**
   - supervisor, ledger, evidence-based states, conditions, flows, names and scopes;
   - slot pools and priorities;
   - named resources (GPUs, licences, boards) with device allocation and time windows;
   - progress and milestones reported by jobs, with bars and ETAs;
   - CPU-time, memory and CPU limits for a job's whole process tree;
   - observing processes started outside nodus (`adopt`), strictly passive and kept apart from
     execution, with per-project blind or no-log defaults;
   - an allowlist view for blinded projects (`blinded`);
   - local notifications, opt-in, recorded in the store only (`notify`);
   - CLI: `submit`, `run`, `ls`, `show`, `tree`, `logs`, `wait`, `cancel`, `rerun`, `archive`,
     `slots`, `priority`, `resource`, `progress`, `resolve`, `stats`, `doctor`, `adopt`,
     `observations`, `unobserve`, `blinded`, `notify`, `project`;
   - the live monitor panel (`nodus watch`).
2. **Next:**
   - shared resources across users (a cooperative calendar and lease files);
   - budgets;
   - delivering notifications beyond the store, and triggers that submit jobs on events (designed,
     not implemented).
3. **Then:**
   - Slurm and SSH backends.

## More documentation

- the website, [www.blancovalentin.me/nodus](https://www.blancovalentin.me/nodus/), with the
  documentation of each release;
- [installing, upgrading and rolling back](https://github.com/manuelblancovalentin/nodus/blob/main/docs/install.md), [deploying on a managed multi-user server](https://github.com/manuelblancovalentin/nodus/blob/main/docs/deploy.md), and a [quick start](https://github.com/manuelblancovalentin/nodus/blob/main/docs/quickstart.md);
- [states, failures, recovery and reruns](https://github.com/manuelblancovalentin/nodus/blob/main/docs/states.md), [observation](https://github.com/manuelblancovalentin/nodus/blob/main/docs/observation.md), [notifications](https://github.com/manuelblancovalentin/nodus/blob/main/docs/notifications.md) and [troubleshooting](https://github.com/manuelblancovalentin/nodus/blob/main/docs/troubleshooting.md);
- the [CLI](https://github.com/manuelblancovalentin/nodus/blob/main/docs/reference/cli.md) and [Python API](https://github.com/manuelblancovalentin/nodus/blob/main/docs/reference/python.md) references, generated from the code;
- [how nodus compares](https://github.com/manuelblancovalentin/nodus/blob/main/docs/comparison.md) and [versions and compatibility](https://github.com/manuelblancovalentin/nodus/blob/main/docs/compatibility.md);
- `man nodus` (installed with the package, or `man -l man/nodus.1` from a checkout);
- a [tldr page](https://github.com/manuelblancovalentin/nodus/blob/main/docs/tldr/nodus.md);
- [agent skills](https://github.com/manuelblancovalentin/nodus/blob/main/skills/README.md) that teach coding agents to run, chain and debug nodus jobs;
- [design notes](https://github.com/manuelblancovalentin/nodus/blob/main/docs/design.md);
- the demos above are recorded with [docs/demo/record.py](https://github.com/manuelblancovalentin/nodus/blob/main/docs/demo/record.py) (real shell, real
  panel), so they can be regenerated after UI changes.

## Community

- Questions and ideas: [Discussions](https://github.com/manuelblancovalentin/nodus/discussions).
- Bugs and requests: [issues](https://github.com/manuelblancovalentin/nodus/issues).
- Contributing: [CONTRIBUTING.md](https://github.com/manuelblancovalentin/nodus/blob/main/CONTRIBUTING.md) and the [Code of Conduct](https://github.com/manuelblancovalentin/nodus/blob/main/CODE_OF_CONDUCT.md).
- Security reports: [SECURITY.md](https://github.com/manuelblancovalentin/nodus/blob/main/SECURITY.md).
- Citing nodus: [CITATION.cff](https://github.com/manuelblancovalentin/nodus/blob/main/CITATION.cff), or the
  Zenodo DOI [10.5281/zenodo.25075852](https://doi.org/10.5281/zenodo.25075852) (all versions; 0.2.0 is
  [10.5281/zenodo.25110614](https://doi.org/10.5281/zenodo.25110614)).

## License

MIT © Manuel Blanco Valentin
