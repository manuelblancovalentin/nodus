## What and why

<!-- What does this change, and what problem does it solve? Link the issue: "Fixes #123". -->

## How it was tested

<!-- New or changed tests, and anything checked by hand (tier, Python version). -->

## Checklist

- [ ] `ruff check src tests tools` and `python -m pytest -q` pass locally.
- [ ] Tests cover the change (a regression test for a bug).
- [ ] `CHANGELOG.md` has an entry under the unreleased version.
- [ ] User-visible behaviour is documented: README, `docs/`, `man/nodus.1`, `docs/tldr/nodus.md`,
      `skills/`, and `docs/reference/` regenerated if the CLI or API changed.
- [ ] No compatibility break, or it is described per `docs/compatibility.md`.
- [ ] No private paths, hostnames or data in code, tests or docs.
