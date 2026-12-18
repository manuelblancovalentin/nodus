---
name: nodus-flows
description: Build nodus job graphs — dependencies with boolean conditions (ok/failed/done/started, and/or/xor/not, time windows), parameter sweeps with matrix expansion, and whole pipelines piped to `nodus submit` as TOML or JSON. Use when jobs must run in order, in parallel with a limit, conditionally on success or failure, or at certain times.
---

# Dependencies, conditions and flows in nodus

## Referring to jobs

Anywhere a job is expected: `12` (id), `prep` (latest job named prep in the current project and
scope, then outwards), relative paths `sweep/prep` (a scope or a flow), absolute paths
`@proj/sweep/prep`, `flow/task`. A matrix task such as `grid/train` means all of its runs;
`grid/train:0` picks one by position and `grid/train:lr=0.1` by its values. `nodus show JOB`
prints a job's full path. Names are bound to ids when you submit, so a typo fails at
once with a hint.

## Conditions (`--when`)

| Atom | True when | False when |
|---|---|---|
| `ok(J)` | J succeeded | J ended any other way |
| `failed(J)` | J ended without success | J succeeded |
| `done(J)` | J ended, either way | never |
| `started(J)` | J was launched | J ended without launching |
| `after("02:00")`, `before("2026-12-24 18:00")` | wall-clock window (`HH:MM`, `YYYY-MM-DD HH:MM`, ISO 8601) | |
| `delay(E, "5m")` | E has been true for 5 minutes (no job sleeps) | E is false |
| `cancelled(J)`, `check(J, "verified")`, `exists("/abs/VERIFIED")` | J was cancelled; J passed that check; the file exists | `exists`: never |

Operators, from tightest to loosest: `!` `&&` `^` (xor) `||`, plus parentheses; `not and xor or`
also work. `--after J` = `ok(J)`, `--after-any J` = `done(J)`, `--after-fail J` = `failed(J)`.
Repeated options are ANDed.

```bash
nodus submit -n report --when 'ok(train) && (failed(check) || done(@other/baseline))' -- python report.py
nodus submit -n cleanup --when '!ok(train)' -- ./cleanup.sh       # only if train didn't succeed
nodus submit -n heavy --when 'ok(prep) && after("02:00")' -- python heavy.py
```

A job waits while the answer is unknown. It starts as soon as the condition becomes true. It ends
as `dependency_failed` when the condition can no longer hold because something failed, or `skipped`
when it was just an untaken branch.

Always quote conditions in single quotes: `!` and `&&` are shell syntax.

## Flows: a whole graph in one submission

Write TOML (or JSON) and pipe it in; nothing starts unless the whole graph is valid (no cycles,
unknown names, duplicate names or unknown fields).

```bash
nodus submit --json < sweep.toml          # {"id": 40, ...}: one id for the whole flow
python make_flow.py | nodus submit        # or generate it
```

```toml
name = "sweep"
max_parallel = 4                    # at most 4 tasks of this flow at once

[defaults]                          # merged into every task
time_limit = "2h"
tags = ["sweep"]

[[task]]
name = "prep"
cmd = ["python", "prep.py"]         # list: run directly; string: through /bin/sh

[[task]]
name = "train"
cmd = "python train.py --lr {lr} --seed {seed}"
matrix = { lr = [0.1, 0.01], seed = [1, 2] }     # 4 tasks: train[lr=0.1,seed=1], ...
after = ["prep"]

[[task]]
name = "report"
cmd = "python report.py"
when = "done(train) && !failed(prep)"            # train = all 4 members
```

**Task fields:** `name` and `cmd` are required. The optional ones are `after`, `after_any`,
`after_fail` (lists of names), `when`, `matrix`, `time_limit`, `grace`, `cwd`, `env` (a table),
`tags`, `tier`, `allow_daemons`, `shell`, `priority` (higher starts first when slots are limited),
`slots` (weight in the slot pools), `needs` (named resources, e.g. `{ gpu = 1 }`) and
`within_window` (with `time_limit`: only start if it finishes before the resource's window closes).

- **References inside a flow:** names refer to sibling tasks first, then to jobs outside the flow
  (`@proj/name` works too). `train:0` or `train:lr=0.1` names one run of a sibling matrix task.
- **Matrix values** are substituted into `{placeholders}` in `cmd`.
- **Using the flow:** it behaves as one job, so `nodus wait 40`, `nodus cancel sweep` and
  `nodus tree sweep` act on the whole flow. Address one task as `sweep/train`.
- **Flow state:** `succeeded` only if every task succeeded or was `skipped` (a branch not taken).
  A task that failed, timed out, was lost, or is `dependency_failed` (a job it required did not
  succeed, inside or outside the flow) makes the flow `failed`; a task cancelled alone makes it
  `cancelled`.

## Scopes

`-s sweep` (or `Scope("sweep")` in Python) puts jobs in a namespace inside the project:
`@proj/sweep/train`. Bare names in conditions look in the current scope first, then outwards.
Use scopes to run the same pipeline several times without name clashes.

## Checklist before submitting a graph

1. Name every task.
2. Quote conditions.
3. Use `max_parallel` for sweeps.
4. Set `time_limit` in `[defaults]`.
5. Run `nodus tree <flow>` after submitting to confirm the shape.
