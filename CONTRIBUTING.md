# Contributing to nodus

Thank you for helping. nodus is maintained by one person in research time, so small, focused
changes with tests get reviewed fastest.

## Before you start

- **Questions and ideas:** open a [Discussion](https://github.com/manuelblancovalentin/nodus/discussions).
- **Bugs:** open an [issue](https://github.com/manuelblancovalentin/nodus/issues/new/choose) with
  the output of `nodus doctor`.
- **Security problems:** don't open an issue. Follow [SECURITY.md](SECURITY.md).
- **Larger changes:** open an issue first, so we can agree on the behaviour before you write code.

## Development setup

nodus runs on Linux only, with Python 3.10 or newer.

```bash
git clone https://github.com/manuelblancovalentin/nodus
cd nodus
python -m venv .venv && . .venv/bin/activate
pip install -e '.[dev]'
ruff check src tests tools
python -m pytest -q
```

The suite takes a few minutes. It uses throw-away stores and stops every process and unit it
starts. Tests for isolation tier A (systemd) run only where a systemd user manager is reachable.
After a run, both of these should print nothing:

```bash
systemctl --user list-units --all 'nodus-*' --no-legend
pgrep -af _shim.py
```

**Never point the tests or your experiments at a store that holds real work**, and never signal
processes you did not start.

## What a change needs

- **Tests:** a regression test for a bug, and tests for new behaviour. Lifecycle tests run on
  both tiers (`TIERS` in `tests/conftest.py`).
- **Evidence-based states:** nodus never reports `succeeded` or `failed` without evidence. When in
  doubt, the answer is `unknown` or `lost`, with evidence lines saying why.
- **No new runtime dependencies** without discussion. The job supervisor (`src/nodus/_shim.py`)
  must stay standard-library only.
- **Docs, in the same change:**
  - for behaviour: `CHANGELOG.md` (under the unreleased version), `docs/guide.md` (and `README.md` when the summary changes) and `docs/design.md`;
  - for CLI changes, also `man/nodus.1`, `docs/tldr/nodus.md`, `docs/reference/cli.md`
    (regenerate with `python tools/gen_reference.py`) and the agent skills in `skills/`.
- **Compatibility:** follow [docs/compatibility.md](docs/compatibility.md). Changes to the store
  format need a schema bump and a migration story.

`docs/design.md` explains the architecture, and `.claude/skills/nodus-dev/SKILL.md` has a module
map and the invariants.

## Pull requests

- One topic per pull request, with a description of what changed and why.
- Commit messages: a short imperative subject, then a body explaining the change.
- CI runs ruff and the test suite on Python 3.10–3.14. It must pass.
- By contributing, you agree that your contribution is licensed under the project's
  [MIT license](LICENSE).

## Code of conduct

Everyone taking part follows the [Code of Conduct](CODE_OF_CONDUCT.md).
