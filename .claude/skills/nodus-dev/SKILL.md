---
name: nodus-dev
description: Conventions for changing the nodus source code itself — module map, invariants that must not break, how to test both isolation tiers safely, and how changes are committed. Use whenever editing, testing or committing code in the nodus repository.
---

# Working on nodus

## Map

| Module | Role |
|---|---|
| `src/nodus/_shim.py` | The per-job supervisor and the `/proc` helpers. **Stdlib only, runs under `python -I`**. Must import nothing from nodus. |
| `launch.py` | Starts the shim: Tier A uses a `systemd-run --user` unit, Tier B a detached process. |
| `reconcile.py` | Records + OS evidence → `Verdict`. Pure: no side effects. |
| `store.py` | Files (the truth), SQLite index (rebuildable), references and scopes, status. |
| `conditions.py` | Condition language: parse, three-valued evaluation, explain. |
| `scheduler.py` | `tick`: admission to a fixed point under the store lock. |
| `jobspec.py` | Submit, flows, validation, matrix expansion. |
| `api.py`, `session.py` | Python API: functions, and the contexts, `Job` and `Cond`. |
| `cli.py` | argparse CLI. |
| `monitor.py`, `tui.py` | Live process data, and the Textual panel (optional extra). |

Design notes are in `docs/design.md`; keep them in step with behaviour changes.

## Invariants

- **The core has no dependencies.** The only exception is `tomli` on Python 3.10. Textual is
  imported only by `tui.py` (the `nodus[tui]` extra).
- **States need evidence.** Never report `succeeded` or `failed` without an `exit.json`. When in
  doubt the answer is `lost` or `unknown`, with evidence lines saying why.
- **Signal safely.** Only signal a job's own cgroup, or PIDs verified against their recorded start
  time (`signal_verified`). Never signal a bare PID.
- **Files are the truth.** Write records atomically (`write_json_atomic`). Anything in SQLite must
  be rebuildable by `reindex`.
- **Keep it daemonless.** Nothing long-lived besides each job's shim; ticks are short.
- **Keep `import nodus` side-effect free and lazy.**
- **References bind at submit time.** Stored conditions use ids (`ok(12)`) and `@epoch` times.

## Testing

```bash
python -m pytest -q -p no:cacheprovider        # whole suite (~1 min), both tiers where available
python -m pytest -q tests/test_tui.py          # panel, headless (Textual pilot)
ruff check src tests
```

- Tests run against throw-away stores (the `home`/`store` fixtures), and their cleanup stops every
  unit and process they created. New tests must use those fixtures; never use the user's real
  store.
- Parametrize lifecycle tests over `TIERS` so both the `systemd` and `detached` tiers are covered.
- After a run, check nothing leaked:
  `systemctl --user list-units --all 'nodus-*'` and `pgrep -af _shim.py` should both be empty.
- Never touch, signal or cancel jobs that the test suite did not create: the machine may be running
  real work.
- CI (GitHub Actions) runs Python 3.10–3.13 with ruff.

## Changes and commits

- Add a `CHANGELOG.md` entry under the unreleased version, and update the `README.md` and
  `docs/design.md` sections the change touches. For CLI changes, also update `man/nodus.1`,
  `docs/tldr/nodus.md` and the agent skills in `skills/`.
- Commit messages: a short imperative subject, then a body saying what changed and why.
- **No AI attribution of any kind:** no `Co-Authored-By` trailers, no "Generated with" lines, in
  commits, tags or PRs.
- The maintainer works directly on `main`: commit and push there, without PRs, unless asked
  otherwise. Never publish to PyPI unless asked.
