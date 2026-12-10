# nodus design notes

This document describes how nodus works as implemented, and why. It is meant for contributors
and for users who want to know exactly what a state means.

## Principles

1. **Evidence over guesses.** A state is derived from durable records plus live OS evidence. When
   evidence is missing, nodus says `lost` or `unknown`; it never invents `succeeded` or `failed`.
2. **No daemon.** A per-job supervisor (the shim) plus short-lived admission ticks. Nothing
   long-running can crash and take every job's state with it.
3. **Files are the truth; the index is a cache.** Every state can be recomputed from the files.
4. **Never signal what we did not start.** Signals go only to a job's own cgroup, or to processes
   verified through a pidfd against their recorded start time.
5. **No root, no system changes.** Everything runs as the user: a user systemd manager when there
   is one, plain processes otherwise.

## Components

```
nodus CLI / Python API ──► store (files + SQLite index) ◄── reconciler (records + /proc + cgroup)
        │                         ▲
        ▼                         │ shim.json / exit.json
     tick (admission) ──► launcher ──► [systemd-run --user unit | detached] ──► shim ──► job tree
        ▲                                                                      │
        └──────────────────────────── on exit: detached tick ◄─────────────────┘
```

| Module | Role |
|---|---|
| `_shim.py` | The supervisor. Stdlib only and run with `python -I`. It is a child subreaper, starts the job in its own session, handles signal forwarding and escalation and time limits, kills leftovers, and writes the records. It also holds the `/proc` helpers. |
| `launch.py` | Writes `intent.json`, `launch.json` and `env.json` (0600), then starts the shim. Tier A uses a `systemd-run --user` unit; Tier B uses a detached process, wrapped in its own scope when launched from inside a service. |
| `reconcile.py` | Turns one attempt's records plus OS evidence into a `Verdict` (state + evidence). It has no side effects. |
| `store.py` | The directory layout, id and attempt allocation (claimed by `mkdir`), the event log, the SQLite index, job and flow status, and `reindex`. |
| `conditions.py` | The condition language: parser, three-valued evaluation and explanations. |
| `pools.py` | Slot pools: limits in `limits.json`, usage per pool, the `nodus slots` summary. |
| `milestones.py` | Progress: file format, incremental reader, folding into milestones, bars. |
| `registry.py` | Named resources: `resources.json`, validation of `needs`, usage, device allocation. |
| `windows.py` | Time windows: parsing, open/closed state and next change, in local time. Pure. |
| `scheduler.py` | The tick: launches waiting jobs whose condition is true, rules out those whose condition is false, and repeats to a fixed point. Also schedules one-shot ticks for time conditions. |
| `jobspec.py` | Single commands and flows: validation, matrix expansion, name resolution, cycle check. |
| `api.py` | Wait, cancel (including unsupervised jobs), rerun and resolve. |
| `session.py` | The Python API: `JobManager`, `Project` and `Scope` contexts, `Job` handles and composable `Cond`itions. |
| `doctor.py` | Read-only environment facts and the choice of tier. |
| `monitor.py` | Live process data for running jobs: the process tree (the cgroup in Tier A, the shim's descendants in Tier B), CPU and memory. Read-only, stdlib only. |
| `tui.py` | `nodus watch`, the Textual monitor panel. Only this module imports Textual, and only when the panel opens. |

## Records

```
jobs/<id>/spec.json          immutable: argv, cwd, project, name, tags, condition, provenance
jobs/<id>/env.json           0600; only while the job waits to launch (flows: one per flow)
jobs/<id>/events.jsonl       cancel_requested, cancelled, dependency_failed, skipped, resolved,
                             rerun_requested, rerun_withdrawn
jobs/<id>/attempts/<n>/
  intent.json                written BEFORE anything starts: time, boot id, tier, unit name
  launch.json                what the shim must run
  launcher.json              tier B: shim pid + start time
  shim.json                  shim and job identities (pid, start time), cgroup, boot id
  exit.json                  exit code or signal, termination reason, rusage, cgroup cpu/memory
  launch_error.json          the launcher could not start the shim
  output.log                 stdout + stderr, appended
```

Attempt numbers are claimed with `mkdir`, so they are never reused, and a crash between claiming
and launching cannot start the same attempt twice.

## States

| State | Meaning | Evidence |
|---|---|---|
| `waiting` | not launched; condition undecided | no attempt |
| `starting` | launched, the shim has not recorded itself yet | intent; unit active or shim process alive |
| `running` | the shim is alive | shim pid + start time match |
| `stopping` | cancel requested, the shim is alive | as above, plus a `cancel_requested` event |
| `running_unsupervised` | the shim died, but job processes are alive | job pid alive, or the cgroup is populated |
| `succeeded` / `failed` | exit record: code 0 / anything else | `exit.json` |
| `cancelled` | stopped at the user's request | `exit.json` + event, or waiting + event |
| `timed_out` | stopped by its time limit | `exit.json` termination `time_limit` |
| `failed_to_start` | exec failed, launch failed, or no shim record 30 s after launch | `exit.json`, `launch_error.json`, or intent age |
| `lost` | processes gone and no exit record | boot id changed, or shim and job both gone |
| `unknown` | evidence cannot be gathered (e.g. the user manager is unreachable) | re-checked on every reconcile |
| `dependency_failed` | the condition became false because something it needed did not succeed | condition explanation |
| `skipped` | the condition became false otherwise (branch not taken, `before()` passed) | condition explanation |

A job stopped by SIGTERM from outside nodus (e.g. a shutdown) is `failed` with termination
`stopped_externally`. `lost`, `unknown` and `running_unsupervised` can be **resolved**
(`nodus resolve ID --as succeeded --note …`). This adds an overlay event; the recorded state and its
evidence are kept.

A flow's state aggregates its tasks:
- `running` if any task is launched; otherwise `waiting` if any is waiting;
- `cancelled` if the flow was cancelled;
- `failed` if any task is `failed`, `timed_out`, `failed_to_start` or `lost`;
- otherwise `succeeded`. Skipped and dependency-failed tasks are consequences, not causes.

## Tier A unit properties

`systemd-run --user --service-type=exec --slice=nodus.slice` with:

- `ExitType=cgroup` (systemd ≥ 250): the unit lives until its cgroup is empty, so the job survives
  a dying shim and becomes `running_unsupervised` instead of being killed.
- `KillMode=mixed`: `systemctl stop` sends SIGTERM to the shim only. The shim forwards it, waits
  `grace`, then SIGKILLs the tree. systemd SIGKILLs everything after `TimeoutStopSec = grace + 15`.
- `OOMPolicy=continue`: an OOM kill inside the job doesn't stop the whole unit.
- `TimeoutStopFailureMode=kill` (systemd ≥ 246): the default would SIGABRT and dump core.

The shim exits 0 after writing `exit.json`, so systemd garbage-collects the unit. CPU is the
cgroup's `usage_usec` minus the shim's own CPU. Memory is the cgroup's `memory.peak`, which includes
the shim (about 10 MiB).

## References and scopes

Every job has a project, an optional scope (a `/`-separated path such as `sweep/lr`) and an
optional name. References are paths, resolved by `Store.resolve_ref`:

- `12`, and `12/task` for a task of flow 12;
- a relative path `a/b/name` is tried from the current scope, then from each enclosing scope up to
  the project root; the first scope where it matches wins;
- `@project/a/b/name` starts at the root of that project;
- in each scope, the last segment is either a top-level job in scope `a/b`, or task `name` of a
  flow named `b` in scope `a`. If both exist the reference is refused as ambiguous (use the id);
- a task segment is a task key (`train[lr=1]`) or a matrix group (all of its runs); `:N` picks the
  Nth run (from 0) and `:k=v,...` the runs whose matrix values include those.

`Store.ref_of(id)` gives the absolute path, which always resolves back to the job. Scopes and the
old `project::scope::name` form of 0.2.0a0 are still read: `::` becomes `/` in the index and in
references. Project names can't contain `/`, `:` or `@`; a default project taken from a git
repository's directory name has those replaced by `-`.

Conditions are stored with the resolved ids (`ok(12)`), so a later job reusing a name never changes
what an existing condition means. Inside a flow file, sibling task names take precedence over the
store.

## Slot pools and priorities

Limits live in `<store>/limits.json` (`{"slots": {"": 14, "vision": 4}}`; `""` is the store-wide
pool); every change is also appended to `<store>/events.jsonl`. A job's `priority` and `slots` come
from its spec; a later `priority` event in its own `events.jsonl` overrides the priority, so the
index stays rebuildable.

Each round of the tick first evaluates every waiting job's condition and rules out the impossible
ones, then sorts the *ready* ones by `(-priority, id)` and admits them in that order while each one
fits:

1. its flow's `max_parallel`;
2. every pool that applies to it (store-wide and its project's, when they have a limit), counting
   the `slots` of jobs in `starting`, `running`, `stopping` and `running_unsupervised`.

When a job doesn't fit a pool, that pool is *blocked* for the rest of the round: lower-priority jobs
can't overtake it even if they would fit, so wide jobs aren't starved. A job wider than a pool's
limit can never fit; it stays waiting with that reason and does not block the pool. The reason a
ready job is held back is stored in the index's `queue` column (derived data, recomputed by every
tick) and shown as `queued`. Slots free up when a job ends: the shim's exit tick admits the next
ones. Limits never preempt.

## Resources and windows

`<store>/resources.json` maps names to `{capacity, devices?, env?, windows?, on_close?}`; changes
are logged in `<store>/events.jsonl`. A job's `needs` (`{"gpu": 2}`) is validated at submit time
(the resource must exist and the count fit its capacity) and stored in its spec and in the index.

Admission (same round, same priority order as slots) checks, per needed resource:

1. **Can never start now:** undefined, wider than capacity, window closed, or (with
   `within_window`) the time limit doesn't fit before the window closes. The job waits with that
   reason and blocks nobody. For a closed window a tick is scheduled at its opening.
2. **No room:** units in use (summed over launched jobs' `needs`) plus this job's exceed capacity.
   Like a full pool, the resource is then blocked for lower priorities.

On launch, devices are picked from those not held by any launched job (`alloc` in the index,
from each attempt's `intent.json`), and passed as `NODUS_RESOURCE_<NAME>` and the configured
variable. A tick is scheduled at the close of every window the job depends on. At the start of each
tick, launched jobs holding a resource whose window has closed get a `window_closed` event, or with
`on_close = "stop"` a `stopped_by_policy` event followed by a normal cancel; status reports the
latter as `cancelled` with termination `stopped_by_policy` (exit code 122).

`schedule_tick` records pending instants in `<store>/timers.json` (with the boot id), so repeated
admission passes don't create a timer or sleeper per pass. A scheduled tick for a store that no
longer exists does nothing.

## Progress and milestones

Each attempt's environment gets `NODUS_PROGRESS` (`attempts/N/progress.jsonl`), `NODUS_JOB` and
`NODUS_ATTEMPT`, set by the launcher after everything else so a job that submits another never
passes its own file on. Jobs append one line per update (JSON or the short text forms); helpers
write a whole line in one `write` with `O_APPEND`, so concurrent writers don't interleave. nodus
only reads the file.

`milestones.py` folds lines into a state: an ordered list of milestones, the current one, and per
milestone `done`/`total`/`fraction`/`weight`/`closed`/`message`. A line without a step updates the
current milestone; with none named, that is a single implicit one (named `""`), which is dropped
when named milestones appear without it having reported anything. Moving to another milestone
closes the current one, which then counts as complete. Overall = weighted mean (closed = 1).

`Reader` keeps the folded state and file offset per path (and restarts on a new inode or a
shorter file), so following a growing file reads only new bytes; the panel caches finished jobs
for good. Flows aggregate their tasks: succeeded = 1, others by their own overall progress (0 if
none), skipped tasks excluded. ETA = elapsed × (1 − f) / f. Nothing is indexed: the files are the
truth and are read on demand.

## Admission (ticks)

A tick takes the store lock (`flock` on local disk), refreshes every job that can still change,
then repeats until nothing changes:
- condition true → launch, if the flow's `max_parallel` allows;
- condition false → `dependency_failed` or `skipped`.

Ticks are triggered by:
- every submit and rerun;
- the shim after a job ends (a detached process);
- a one-shot transient timer (Tier A) or sleeper process (Tier B) for each future `after(…)` time;
- every `ls`, `show`, `tree`, `stats` and `wait`, unless in read-only mode (`policy.py`), where they
  only refresh status (`scheduler.refresh_or_tick`) and `tick()` itself refuses.

**Reruns.** `api.rerun` validates (not `unknown`, not active, condition not false unless
ignored, resources still big enough), stores the requester's environment as the job's `env.json`
(0600, consumed at launch) and appends `rerun_requested` (`after_attempt` = the latest attempt
number, the requester, the environment differences from the submission provenance). While no
attempt newer than `after_attempt` exists, `status()` reports `waiting` (or, after a later
`dependency_failed`/`skipped` event from a tick, that state; after `rerun_withdrawn`, whatever the
last attempt was). The tick selects every `waiting` task, so reruns take the same path as new jobs.
`launch` writes `origin` (submit/rerun) and `env_source` into `intent.json`.

**Flow state** is `states.flow_state(counts, cancel_requested)`: active > waiting > unknown >
cancelled-with-an-unsuccessful-task > failed (`FLOW_FAILURES` = execution failures and
`dependency_failed`) > a task cancelled > succeeded (every task succeeded or `skipped`).

**Accounting.** The index's `attempts` table has one row per attempt (`started`, `ended`, `cpu_s`,
`wall_s`, `final`), filled from the attempt files by `refresh()`; final rows are never re-read, and
`reindex` rebuilds them. `jobs.cpu_s` stays the latest attempt; totals sum `attempts`.

`started(x)` is true as soon as `x` has an attempt, so jobs that depend on it start in the same
tick that launched `x`.

## The monitor panel

`tui.py` only reads the store, except for the actions the user confirms (cancel, rerun, archive),
which go through `api`. Every refresh calls `refresh_active()`; every fifth one runs a full tick, so
the panel also keeps admission moving. With `read_only` it never ticks and its actions do nothing;
with `no_logs` the log tab returns before any path to `output.log` is opened. The table is rebuilt from the index on each refresh and cells
are only rewritten when they change; with ~200 jobs a refresh takes about 20 ms. Logs are tailed
incrementally (the last 256 KiB on first view). CPU% is the difference between two cumulative CPU
samples, from the cgroup in Tier A and from `/proc` in Tier B.

Archiving is an `archived`/`unarchived` event in the job's log, mirrored in the index's `archived`
column; `ls` and the panel skip archived jobs. Nothing is deleted.

## Observed processes (`adopt`)

An observed job records a process nodus did not start. Each observation is an attempt whose
`launch.json` carries an `adopt` record:
- identity: pid, start time, boot id, hostname;
- the outcome evidence configured;
- the progress source.

The shim runs in **watch mode** for it: a stdlib loop that holds a pidfd (or polls `/proc`) and
samples CPU and RSS of the process and its descendants. It also feeds the progress source into the
attempt's `progress.jsonl`:
- the log, through tqdm or a regex;
- a JSON snapshot, re-read when its inode, size or mtime changes;
- JSONL, tailed with truncation and rotation handled.

When the process ends, the watcher reads the completion record and runs the success check. Then it
writes `exit.json` with `status: observed_ended`, `exit_code: null`, and the evidence.

Invariants:
- **Never acted on.** The watcher has no code path that signals or modifies the process. In the
  API, `cancel` skips observed jobs for every caller, `_kill_unsupervised` refuses them, `rerun`
  raises, and the tick never admits them. `unobserve` stops only the watcher: its unit, or its own
  verified PID. A SIGTERM to the watcher ends the watching without recording an outcome.
- **No inferred success.** The reconcile verdict is `succeeded` or `failed` only from a completion
  record (newer than the process) or a success check. Everything else is `unknown`: the process
  vanishing, a reboot, an unwatched end, a removed observation. Dependents of an `unknown` job
  keep waiting.
- **No ownership.** `managed()` (what `adopt --scan` excludes) lists only the observed PID, not its
  descendants. Observed jobs take 0 slots unless `--slots` asks for it, and no resources.
- **Logical job vs attempts.** `adopt PID --job JOB` appends an attempt. It is accepted when the
  job is not being watched, or to re-watch the same (pid, start time) after the watcher died.

The acceptance tests (`tests/test_adopt.py`) run a sentinel process with a child. Both record
every catchable signal and keep heartbeats. The tests snapshot nice, scheduling policy, affinity,
limits, environment, cgroup, process group and session, and OOM score, before and after every
nodus operation:
- API, bulk and project-wide cancel;
- every CLI command;
- ticks and reindex;
- the panel's actions and its shutdown;
- a stopped watcher, a reopened store, re-watching and unobserving.

## Known limitations (0.2.0a)

- **Tier B:**
  - descendants that leave the job's session can only be found while the shim lives;
  - CPU used by children that a `SIGCHLD=SIG_IGN` parent auto-reaps is not counted.
- Slot pools and resources are counted, not measured: nodus doesn't check that a job uses only the
  GPUs it was given, or how much CPU it takes.
- Resources are per store (per user); there is no cross-user coordination yet.
- Windows use local time; a window that crosses a DST change is computed on wall-clock times.
- Flows can't be rerun as a whole yet; rerun individual tasks.
- An observed process's exit code is unknowable; outcomes need a completion record or a check.
  Observation is local to the host it runs on.
- `ls` and ticks re-evaluate every non-terminal job. That is fine for thousands, untested beyond.
