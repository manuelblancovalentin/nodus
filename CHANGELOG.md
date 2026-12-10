# Changelog

## 0.2.0a1 (unreleased)

### Added

- **Jobs can be referred to by name everywhere an id is accepted:** conditions, `--after`, flow
  files and every command.
  - Forms: `prep`, `project::prep`, `project::scope::prep`, `flow/task`, `project::flow/task`.
  - Names are bound at submit time, with hints on typos.
  - Flow tasks can depend on jobs outside their flow.
- **Scopes** (`--scope`, `Scope(...)`): nested namespaces inside a project.
- **The monitor panel**, `nodus watch` (or bare `nodus` in a terminal), modelled on the 0.1
  dashboard: a tree of projects, scopes, flows and jobs with live CPU%, memory and runtime; details
  with condition evaluation; live numbered logs; process tree; dependency graph. Cancel, rerun,
  archive, filter and fold from the keyboard. Optional: `pip install 'nodus[tui]'`.
- `nodus archive JOB...` (and `--undo`): hide finished jobs from `ls` and the panel without deleting
  anything; `ls --archived` shows them.
- `python -m nodus`.
- A man page (`man nodus`, installed with the wheel), a tldr page, and agent skills (`skills/`) for
  running jobs, building flows, the Python API and diagnosing failures.
- Evidence now says when leftover processes were killed after the job exited.
- **Python API:**
  - `JobManager`, `Project` and `Scope` context managers that carry defaults;
  - `Job` handles, which are their id as an int;
  - conditions built with `&`, `|`, `^` and `~`, plus `nodus.after()` and `nodus.before()`;
  - `nodus.flow()` from a dict;
  - `nodus.job()` and `nodus.jobs()` lookups.

### Fixed

- Cancelling a job in its first instant now gives `cancelled` immediately. It used to show
  `starting`, then `failed_to_start` after 30 s.
- Times in stored conditions are written as `@epoch`, so dates before 2001 round-trip.

## 0.2.0a0

A complete rewrite. Incompatible with 0.1.x, which remains available under the git tag
`legacy-0.1.1`.

### Added

- **Per-job supervisor (shim).**
  - Child subreaper; runs the job in its own session.
  - Atomic `shim.json` and `exit.json` records.
  - Signal forwarding with a grace period, then SIGKILL of the whole tree.
  - Time limits.
  - Leftover processes are killed when the job's main process exits (`--allow-daemons` to keep them).
- **Two isolation tiers.**
  - Tier A, `systemd-run --user` units: cgroup containment, exact CPU and memory accounting, jobs
    survive their supervisor.
  - Tier B, detached supervisor, for systems without a user manager.
- **Evidence-based states:** `running_unsupervised`, `lost`, `unknown`, `failed_to_start`, etc.
  Every state carries the evidence behind it.
- **Launch conditions:**
  - `ok()`, `failed()`, `done()`, `started()`, `after()` and `before()`;
  - combined with `&&`, `||`, `^`, `!` and parentheses, using three-valued evaluation;
  - `--after`, `--after-any` and `--after-fail` shorthands;
  - failure propagation as `dependency_failed`, and `skipped` for branches not taken.
- **Flows**, read from stdin in TOML or JSON:
  - matrix expansion, defaults, `max_parallel`;
  - validation: cycles, unknown or duplicate names, unknown fields;
  - one id for the whole graph.
- **CLI:** `submit`, `run`, `ls`, `show`, `tree`, `logs`, `wait`, `cancel`, `rerun`, `resolve`,
  `stats`, `doctor`, `tick`, `reindex`. Exit codes are fixed for every terminal state.
- **Provenance:** command, cwd, executable, git commit, branch and dirty-diff hash, an allow-listed
  environment, host and user.
- **Secrets:** the environment is passed through a 0600 file that is deleted when the job starts.
- **Storage:** files are the source of truth, with a rebuildable SQLite (WAL) index. On network
  filesystems the index moves to local disk automatically.
- **The monitor panel**, `nodus watch` (or bare `nodus` in a terminal), modelled on the 0.1
  dashboard: a tree of projects, scopes, flows and jobs with live CPU%, memory and runtime; details
  with condition evaluation; live numbered logs; process tree; dependency graph. Cancel, rerun,
  archive, filter and fold from the keyboard. Optional: `pip install 'nodus[tui]'`.
- `nodus archive JOB...` (and `--undo`): hide finished jobs from `ls` and the panel without deleting
  anything; `ls --archived` shows them.
- `python -m nodus`.
- A man page (`man nodus`, installed with the wheel), a tldr page, and agent skills (`skills/`) for
  running jobs, building flows, the Python API and diagnosing failures.
- Evidence now says when leftover processes were killed after the job exited.
- **Python API:** `nodus.submit`, `submit_flow`, `wait`, `cancel` and `status`. `import nodus` is
  side-effect free.
- **License:** MIT. Releases 0.0.x to 0.1.1 shipped an empty LICENSE file.
