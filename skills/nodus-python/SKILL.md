---
name: nodus-python
description: Drive nodus from Python — submit jobs and dependency graphs with JobManager/Project/Scope context managers, compose conditions with & | ^ ~, wait for results and read logs. Use when writing a Python script, notebook or experiment driver that launches and orchestrates background jobs with nodus.
---

# The nodus Python API

`import nodus` has no side effects (no logging setup, no output, lazy imports). A `Job` *is* its
integer id (it subclasses `int`), with methods on top.

```python
import nodus
from nodus import JobManager, Project, Scope

with JobManager():                                  # store: $NODUS_HOME or ~/.local/state/nodus
    with Project("vision", tags=["v3"]):             # project + defaults for everything inside
        with Scope("sweep", time_limit="2h"):       # namespace: jobs are @vision/sweep/<name>
            prep  = nodus.submit(["python", "prep.py"], name="prep")      # list = argv
            check = nodus.submit("python check.py", name="check")        # str = /bin/sh -c
            train = nodus.submit("python train.py", name="train", when=prep & ~check)
            rep   = nodus.submit("python report.py", when=train.done | check.failed)
            res = rep.wait()            # {'state': 'succeeded', 'exit_code': 0, 'cpu_s': ..., ...}
```

## Conditions

- **A `Job` in a condition means it succeeded.** `job.ok`, `job.failed`, `job.done` and
  `job.started` give the other atoms.
- **Operators:** combine with `&` (and), `|` (or), `^` (xor) and `~` (not).
- **Time windows:** `nodus.after("02:00")`, `nodus.before(datetime(...))`, and
  `nodus.delay(cond, "5m")` (true once `cond` has held for 5 minutes).
- **Strings work too:** `when="ok(prep) && failed(@other/job)"`. A list of conditions is ANDed.
- `after=job` (or a list) is shorthand for `ok(...)`.
- **Never use `and`, `or`, `not` or `if job:`** on jobs or conditions. They raise `TypeError` on
  purpose, because Python would otherwise silently ignore the job's state.

## Defaults

`JobManager(home=None, project=None, **defaults)`, `Project(name, **defaults)` and
`Scope(name, **defaults)` all accept these defaults: `cwd`, `tags`, `time_limit` (`"2h"` or
seconds), `grace`, `tier` (`"systemd"` or `"detached"`), `allow_daemons`, `env` (extra variables,
a dict), `shell`, `priority`, `slots`, `needs` and `within_window`. Inner contexts override outer ones, and keyword arguments to `submit`
override all of them.

Contexts can be omitted entirely: `nodus.submit(...)` then uses the default store and project.

## Job handles

| | |
|---|---|
| `j.state`, `j.status()` | current state / full status dict (refreshed on each access) |
| `j.wait(timeout=None)` | block until finished; returns the status dict |
| `j.cancel()` | stop the whole process tree |
| `j.rerun(ignore_condition=False)` | request a new attempt; it waits for admission like a new job; returns the state |
| `j.unobserve()` | observed jobs only: stop watching (the process is not touched) |
| `j.logs()`, `j.log_path` | output of the latest attempt |
| `j.name`, `j.spec`, `j.children()` | metadata; flow tasks |

## Progress (code running as a nodus job)

- `nodus.progress(0.4)`, `nodus.progress(3, 10, step="train", message="epoch 3")`: report; moving
  to another `step` closes the current milestone.
- `nodus.steps("prep", "train", "eval")` (weights: `nodus.steps(prep=1, train=5)`; workers
  side by side: `parallel=True`): declare milestones up front so the panel shows them all.
- `for x in nodus.track(items, step="train"):` reports `i/total` every 0.5 s, like tqdm.
- `nodus.check("case1", passed)`: a named check (True/False or "pass"/"fail"/"skip").
- Loops: `nodus.state("busy")`, `nodus.cycle()`, `nodus.beat()`; `nodus.metric("loss", 0.2)`.
- All of them return False and do nothing when not running under nodus.

## Other functions

- `nodus.flow(dict_or_toml_text, name=..., scope=...)`: submit a whole graph (same schema as flow
  files: see the `nodus-flows` skill). It returns a `Job` for the flow.
- `nodus.job("prep")` or `nodus.job("@vision/sweep/prep")`: look up one job by reference
  (paths, as on the command line); `job.ref` is its absolute path.
- `nodus.jobs(project=..., scope=..., state="failed")`: a list of `Job`s.
- `nodus.set_slots(14)` / `nodus.set_slots(4, project="p")` / `nodus.set_slots(None)` caps how
  many jobs run at once; `nodus.slots()` lists the pools. `job.set_priority(n)` reorders a waiting
  job and `job.queue` says why a ready job is still waiting. Only change limits if the user asks.
- `nodus.add_resource("gpu", devices=[0, 1], env="CUDA_VISIBLE_DEVICES")` defines a resource;
  `submit(..., needs={"gpu": 1})` asks for it and `job.alloc` says which devices it got;
  `nodus.resources()` lists capacity, use and windows. Define resources only if the user asks.
- `nodus.adopt(pid, name=..., completion_file="done.json", progress_from="tqdm")` observes a
  running process nodus did not start (also `progress_file=`, `progress_map=`, and `job=` or
  `external_id=`/`external_attempt=` for a resumed run). It is never signalled, scheduled or
  depended on: `cancel()`, `rerun()` and conditions on it refuse. `nodus.observations()` lists,
  `job.observation` inspects, `nodus.unobserve(job)` forgets the watch. `nodus.blinded_view()` is
  the allowlist view for blinded projects.
- `nodus.wait([a, b], timeout=...)` returns `{id: status}`; `nodus.cancel([...])` stops several
  jobs.

## Errors

- `nodus.store.StoreError`: an unknown or ambiguous reference. The message includes a hint
  (`there is one at @p2/prep`).
- `nodus.conditions.ConditionError`: a malformed condition.
- `ValueError`: an invalid name or option.
- `TimeoutError`: `wait(timeout=...)` expired.

## Patterns

```python
# fan-out / fan-in
runs = [nodus.submit(f"python run.py --seed {s}", name=f"run{s}") for s in range(8)]
agg = nodus.submit("python aggregate.py", when=nodus.AND(*[r.done for r in runs]))

# fallback branch
main = nodus.submit("python fast_path.py", name="fast")
slow = nodus.submit("python slow_path.py", name="slow", when=main.failed)
final = nodus.submit("python publish.py", when=main | slow)
```

`nodus.AND` and `nodus.OR` are only conveniences for many operands; prefer `&` and `|` otherwise.
