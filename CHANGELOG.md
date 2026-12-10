# Changelog

## 0.2.0a0 (unreleased)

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
- **Python API:** `nodus.submit`, `submit_flow`, `wait`, `cancel` and `status`. `import nodus` is
  side-effect free.
- **License:** MIT. Releases 0.0.x to 0.1.1 shipped an empty LICENSE file.
