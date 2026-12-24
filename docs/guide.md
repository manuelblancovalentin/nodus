# The nodus guide

Everything nodus does, one topic per section. The [README](../README.md) has the install and a
quick start; [agents.md](agents.md) covers AI coding agents; `man nodus` and the
[CLI reference](reference/cli.md) list every option.

**Contents:** [The monitor panel](#the-monitor-panel) · [Referring to jobs](#referring-to-jobs) · [Conditions](#conditions-jobs-that-start-on-logic) · [Flows](#flows-a-whole-graph-as-one-job) · [Slots and priorities](#slots-and-priorities) · [Resources](#resources-gpus-licences-boards-and-time-windows) · [Progress and milestones](#progress-and-milestones) · [Limits](#limits-cpu-time-memory-and-cpus) · [Reruns and accounting](#reruns-and-accounting) · [Observing processes nodus did not start](#observing-processes-nodus-did-not-start) · [Read-only and blinded monitoring](#read-only-and-blinded-monitoring) · [How it works](#how-it-works-short-version) · [Exit codes](#exit-codes) · [Python API](#python-api)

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
- **Details (bottom left).** Progress with one bar per milestone (a flow: one per task), each on
  one line with its count and estimate, command, working directory, PID, attempt and tier, the
  job's files (log, progress reports, exit record, attempt directory), git commit, tags, live CPU
  and memory, why a job is queued, and its condition with each part marked as met or not. A click
  on `⧉` copies the path or PID beside it; `C` copies the selected job's log path.
- **Steps in parallel** show as rows under their job, with no job number: see
  [Steps in parallel](#steps-in-parallel).
- **Right-hand tabs.** `l` the live log with line numbers (`f` pauses following), `p` the process
  tree with per-process CPU and memory (for a flow: all its running tasks), `g` the dependency graph.
- **Long names** are cut in the middle, so the end (often what differs: `run-07`) stays visible;
  the row under the mouse or cursor scrolls its full name (the tree lines stay still), and the
  mouse shows it as a tooltip.
- **Selecting text.** Drag over the log or the details to select, `Ctrl+C` to copy; `c` copies
  the selected job's reference. (Or hold Shift, or Option in macOS terminals, for the terminal's
  own selection.)
- **While you were away.** On opening, a summary of what ended since the panel was last open:
  ✅ completed, ❌ failed or stopped, 🔵 running. Any key closes it; `nodus recap` prints the
  same. The panel also shows it when you come back to its window after ten minutes elsewhere (in
  terminals that report focus). Only you looking counts: `nodus recap --json`, and `nodus recap`
  into a pipe (agents, scripts), leave the mark alone unless given `--mark`.
- **Views.** `2` shows the stats: histograms of finished jobs per project, tag, name or day (`m`
  changes the metric: outcome and success rate, run time, CPU time, peak memory, CPU efficiency,
  queue wait; `g` the grouping), as `nodus stats --hist` does. `3` lists the stores you have used,
  with their projects. `1` goes back to the jobs.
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
| `c`, drag, `Ctrl+C` | copy the job's reference; select text in the log or details, copy it |
| `b` | ring the terminal bell when a job ends (`nodus watch --bell` starts with it on) |
| `1` `2` `3` | jobs, stats, stores |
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
| `state(job, "name")` | the job has entered that state (`nodus progress --state name`), even if it moved on since | the job ended without entering it |
| `stalled(job)` | the job has been silent longer than its `--stall-after` while running, even if it reported again since | the job ended without that happening |
| `plateau(job, "loss")` | the job's metric has reached a plateau by its spec's rule | the job ended without one |
| `metric(job, "loss") < 0.05` | some value the job reported satisfied it (also `<=`, `>`, `>=`) | the job ended without that |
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

**What a job reports.** `state()`, `stalled()`, `plateau()` and `metric()` read the other job's
progress file (see [Jobs without an end](#jobs-without-an-end-states-cycles-heartbeats-gauges) and
[Metrics and convergence](#metrics-and-convergence)). They mean that
something **has happened**, not that it is true right now: nothing runs nodus continuously, so a
`ready` that lasts a second between two looks is still seen, and a job that was released is never
held again; `metric(train, "loss") < 0.05` means "has been below", not "is below now". A job that
ends without it happening makes its dependents skip. While a job waits on `check()`, `state()`,
`plateau()` or `metric()` of a running job, nodus looks again every 15 seconds, and at once (at
most once a second) when the job reports through `nodus progress` or the Python helpers; for
`stalled()` it looks at the moment
the silence would pass the limit. `stalled(job)` is refused at submit if that job declares no
`--stall-after`.

```bash
nodus submit -n server --stall-after 10m -- ./serve.sh
nodus submit --when 'state(server, "ready")' -- ./client.sh      # start once the server is ready
nodus submit --when 'stalled(server)' -- ./notify.sh             # act on a hang
nodus submit --when 'plateau(train, "loss")' -- ./evaluate.sh    # evaluate once training stops improving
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
  stopped short of its total, its bar keeps what it reported and says "moved on". Steps that run
  side by side are different: see [Steps in parallel](#steps-in-parallel).
- **Overall progress** is the weighted mean of the milestones (weights default to 1; declared
  milestones not started yet count as 0).
- **The ETA** is measured, not drawn as a line from the start: see [How the ETA is
  estimated](#how-the-eta-is-estimated). It shows once the job is 2 % done and has run a minute.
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
  `nodus progress 0.5 --job JOB` reports for that job. The record also has `eta_range_s`
  (`[low, high]`), `eta_basis` (`siblings`, `rate` or `line`), `eta_partial`, `parallel`, and per
  milestone `started_at`, `ended_at` and its own `eta_s`.
- **The file format:** one JSON object per line (`{"step": "train", "done": 3, "total": 10,
  "message": "...", "weight": 2}`, `{"progress": 0.42}`, `{"steps": [...]}`), or the text forms
  `0.42`, `42%`, `3/10`, `train 3/10`. Lines nodus can't read are skipped. Each job also gets
  `$NODUS_JOB` and `$NODUS_ATTEMPT`.
- **Times:** a line may carry its time, `"t"` in epoch seconds (`nodus progress` and the Python
  helpers add it). A line without one, such as `echo 'train 3/10' >> "$NODUS_PROGRESS"`, gets the
  time it arrived: the job's supervisor notes every few seconds how far the file has grown
  (`progress.times` beside it; 2 s at first, at most 30 s apart). Jobs started by nodus 0.3.0 or
  older have no such notes; their untimed lines give only the straight-line estimate from the
  job's start (`eta_basis` `line`).

### Steps in parallel

A job whose workers run side by side reports one step per worker. Declare them, and say they run
in parallel:

```bash
nodus progress --steps node-01 node-02 node-03 node-04 --parallel   # once, at the start
nodus progress 3/1342 --step node-02                                # from each worker
```

```python
nodus.steps(*[f"node-{i:02d}" for i in range(1, 37)], parallel=True)
nodus.progress(k, 1342, step=f"node-{i:02d}")
```

- **A step reporting does not close the others.** Without `--parallel` nodus notices it the first
  time a step that another one closed reports again, and from then on treats the job's steps as
  parallel.
- **The job's progress is the whole job's:** each step counts its own share (`8/24 done` in the
  row). The panel lists each running step on a row of its own under the job, with no job number,
  its own bar and its own estimate; the details list the running ones and count the rest
  (`✓ 8 done · 15 waiting`).
- **Declare them all.** nodus cannot know that 36 steps are coming when only 3 have reported. A
  job whose steps were not declared shows its estimate as a lower bound: `eta ≥ 47m`.
- **A step that ends without reporting its total** (a worker that stops at 231/256) is assumed
  finished once it has been silent for ten of its usual gaps, and at least five minutes, while the
  others kept reporting: the details say `quiet`, and it no longer holds up the estimate.

### How the ETA is estimated

nodus knows when every step reached every fraction, and uses those times:

- **A step like others that finished** (the same name with its digits aside: `node-07` like
  `node-03`) is expected to take, from its current fraction to its end, what those took from that
  fraction to theirs. This captures a step's shape: one that runs fast at first and slowly at the
  end is predicted correctly from its first percent. The range is what the finished ones took.
- **Otherwise, a step's recent rate:** its progress over the last quarter of its run (at least two
  minutes). Once it has been silent longer than one and a half of its usual gaps between reports,
  the silence counts too: an estimate of one minute that sees no report for three minutes grows.
- **The whole job** fills its slots: as many steps of a kind at a time as were ever seen running
  at once, one at a time for a job whose steps run in sequence. Running steps end when their
  estimates say; declared steps that have not started take what their finished siblings took (or,
  before any finished, what the running ones are expected to take; for unlike steps, their weight
  at the job's recent rate).
- **The range** is shown when it is wide enough to matter, `eta 58m–1h12m`; otherwise a single
  value. It is the spread of what the finished siblings took, or of the rate over four parts of
  the recent window. It is a range of what was seen, not a statistical interval.
- **Measured on a real run** of 10.5 hours (36 alike steps three at a time, each fast at first and
  slow at the end, after a few short unlike ones): the old straight line from the start was at 37
  to 85 % of the real remaining time for most of the run. The new estimate is within 1 % from the
  first hour, once two steps had finished. A step's own estimate is within 2 %, against 30 to 70 %
  with its own rate alone.
- **`eta ≥ 1h10m`** means steps may come that were not declared: the time for the steps seen so
  far, which the job will take at least.
- **Without times** (a job started by nodus 0.3.0 or older that writes lines without `"t"`), the
  estimate is the straight line from the job's start, `elapsed × (1 − f) / f`, without a range.

### Jobs without an end: states, cycles, heartbeats, gauges

Some jobs have no fraction to report: a polling or ingest loop, a service, a watcher. They report
these instead, combined freely with each other and with the progress above:

```bash
nodus progress --state fetching          # the current state; it may change back and repeat
nodus progress --cycle                   # one more cycle done (or --cycle 1234: the count)
nodus progress --gauge queue=42          # a level that goes up and down (repeatable)
nodus progress --beat                    # alive; any other report counts too
nodus progress --primary state           # what compact views show: progress, state, cycles or a gauge
nodus submit --stall-after 10m -- ./serve.sh
```

```python
nodus.state("fetching"); nodus.cycle(); nodus.gauge("queue", 42); nodus.beat()
nodus.submit("./client.sh", when=server.entered("ready"))   # or when=server.stalled
```

- **State:** nodus shows the current one and the time spent in it (`fetching 12s`), and keeps the
  recent changes. It never moves the bar or the ETA.
- **Cycles:** the count, the last cycle's duration and the recent rate (`cycle 1,234 · 42s · 85/h`).
  No ETA: there is no end.
- **Gauges:** the last value, with its minimum and maximum. Never turned into a fraction or an ETA.
- **Stalled:** with `--stall-after DUR`, a running job that writes no progress line of any kind for
  longer than DUR (counted from its start if it never writes one) shows as `running · stalled 14m`
  in `ls`, the panel and `show`. That is distinct from `lost` and `unknown`, which are about the
  process; here the process is alive but silent, which is what a job stuck on a lock or a dead
  mount looks like. **It is only shown, and testable with `stalled()`:** nodus never stops,
  fails or retries the job for it.
- **Which one shows:** compact views (the `PROGRESS` column, the panel's row) show the primary
  kind: the one named with `--primary` (at submit, or by the job), or else the first one the job
  reported. `show`, the panel's details and `show --json` show all of them; the JSON `progress`
  record gains `primary`, `state`, `cycles`, `gauges`, `last_activity_at` and `stalled`.
- **In the file:** `{"state": "fetching"}`, `{"cycle": 1}`, `{"cycles": 1234}`, `{"beat": 1}`,
  `{"gauge": "queue", "value": 42}`, `{"primary": "state"}`, or the text forms `state=fetching`,
  `cycle`, `cycle=1234`, `beat`, `gauge queue=42`. nodus 0.3.0 ignores all of these, so jobs on a
  store shared with an older version are read correctly by both. Lines written without a time
  (plain `echo`) count as written when nodus reads the file; `nodus progress` and the Python
  helpers add exact times, which `stalled()` needs to see a silence that is already over.
- **Hidden views:** `--progress-only` shows state and gauge names (like step names); `nodus
  blinded` shows cycle counts and the time of the last report, never names.

### Metrics and convergence

For an optimisation or a training run, "epoch 40/100" says how much of the budget is spent, not
whether it is still worth spending. A metric is a named number over time:

```bash
nodus progress --metric loss=0.231 --metric val_acc=0.912
nodus progress --metric-spec 'loss:min,target=0.05,plateau=0.1%/20'
nodus submit --metric-spec 'loss:min,plateau=0.1%/20,smooth=5' -- python train.py   # or declared up front
```

```python
nodus.metric_spec("loss", "min", target=0.05, plateau="0.1%/20")
nodus.metric("loss", loss)
```

- **The spec** says how to read it: `min` or `max` (which way is better), `target=X` (good
  enough), `plateau=R/N` and `smooth=W`. A spec the job sends wins over one given at submit;
  `show` says which applied. Without a direction a metric is a named number with a history: no
  best, no trend, no plateau.
- **Plateau:** the metric is on a plateau when its best value improved by less than R over the
  last N points. R is relative (`0.1%`) or absolute (`0.001`); `0/N` means no improvement at all.
  For a curve like 1/t with `0.1%/20`, the improvement over 20 points from point k is 20/k, so
  the plateau comes at point 20,001.
- **Noise:** a lucky low value from noise sets a best that the real curve takes a while to reach,
  and the best stays flat meanwhile, which looks like a plateau. `smooth=W` uses the median of the
  last W values, which ignores single outliers; use it for noisy metrics such as a training loss,
  not for exact ones such as an error count. Noise that remains still moves the plateau a little,
  earlier or later; choose R well above it.
- **Target:** shown as the distance to it and an estimate of when it will be reached, linear in
  time over the last N points (20 without a plateau rule): `target 0.05 in ~35m`. It reads
  "unknown" when the value is flat or going the wrong way, and the estimate is optimistic for a
  curve that slows down. A plateau short of the target is shown as `plateau above target`, the
  useful warning ("stuck at 12").
- **What shows:** `loss 0.0612 (best 0.0598) · improving 2.1%/20 · target 0.05 in ~35m`, or
  `loss 0.0601 · plateau since 14:20`. `show` and the panel's details add a small chart;
  `show --json` has each metric under `progress.metrics` with its last, best, lowest and highest
  values, the spec, the trend, the plateau and target times and the series (`ls --json` leaves
  the series out). A search with a budget is a fraction plus a metric: `trials 37/200 · best 0.081`.
- **Storage:** the file is the job's and is never rewritten. nodus keeps at most 512 points per
  metric for the chart, merging neighbours with their low and high values (older points are
  coarser); the last, best, lowest and highest values and the count are kept exactly.
- **Only shown:** a plateau never changes a job's outcome or stops it. A job that should stop at a
  plateau stops itself; another job can start on `plateau()`.
- **In the file:** `{"metric": "loss", "value": 0.231}`, `{"metric_spec": "loss", "goal": "min",
  "target": 0.05, "plateau": "0.1%/20", "smooth": 5}`, or the text form `metric loss=0.231`. nodus
  0.3.0 ignores them.
- **Hidden views:** a metric's value is a result. `--progress-only` shows only that a metric is
  reported and how many points (`loss: reported, 312 points`); `nodus blinded` shows nothing of
  metrics.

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

**Archiving** hides finished jobs from `ls` and the panel without deleting anything
(`ls --archived` shows them, `nodus archive --undo JOB` brings one back). nodus does it on its own
by age: succeeded, cancelled and skipped jobs 3 days after they end, failed ones after 14.
`nodus archive --auto` shows the policy; `--auto succeeded=1d,failed=4w` or `--auto off` changes
it for the store. `nodus stores` lists the stores you have used, with job counts (`--projects`
per project).

**Packing** makes archived jobs take less room. A finished job keeps about nine small files
(about 32 KB of disk on ext4, XFS or NFS, where each file takes at least a 4 KB block) and its
logs. `nodus archive --pack` keeps each archived job's records in one zip (`meta.zip`) and gzips
its log and progress reports (`output.log.gz`; `zless` reads it). Everything reads a packed job
as before (`show`, `logs`, `ls --archived`, stats, `rerun`); `--unpack JOB` restores the exact
files, and so does anything that writes to the job, such as `archive --undo`. `--pack-after 30d`
packs archived jobs automatically that long after archiving (off by default), in a low-priority
background pass of at most 30 seconds an hour. Packing is checked before anything is removed and
can be interrupted at any point. Every nodus that uses the store must be 0.4.0 or later: older
versions do not see packed jobs.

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
  exit codes, timings, progress numbers, state and gauge names, and resource usage, and the store
  still holds everything. Metric values are results: only their names and point counts show.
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
ids, `not started`/`alive`/`not alive`, timestamps, numeric progress (cycle counts included) and
resource use. It reads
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
