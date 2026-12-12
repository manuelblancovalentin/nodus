# Releasing nodus: runbook and checklist

Releases use `.github/workflows/release.yml` with PyPI Trusted Publishing: no API tokens exist.

The repository and indexes are already configured:
- **PyPI**: a Trusted Publisher for workflow `release.yml`, environment `pypi`.
- **TestPyPI**: a Trusted Publisher for the same workflow, environment `testpypi`.
- **GitHub environment `pypi`**: the maintainer approves each run (self-approval allowed, no
  admin bypass), and only tags matching `v*` may deploy.
- **GitHub environment `testpypi`**: a required reviewer, and only `main` may deploy.
- **Zenodo**: active for the repository. **Publishing a GitHub Release, including a pre-release,
  creates a permanent Zenodo deposit.** Drafts don't.

## How a release flows

```
main ─► Run workflow "Release" on main ─► build once ─► checks ─► clean installs 3.10–3.14,
          (rehearsal run)                  │                          and a lock of the candidate
                                           │                          installed with pipx --lock
                                           └─► approve `testpypi` ─► upload ─► TestPyPI serves
                                                                               the same hashes
push tag vX on that commit ─► find the rehearsal run ─► download its artifacts ─► same hashes,
          (production run)    same as TestPyPI ─► approve `pypi` ─► upload ─► PyPI serves the
                              same hashes ─► install from PyPI ─► locks from PyPI, one per
                              Python, checked and installed ─► attest ─► DRAFT GitHub release
publish the draft by hand ─► Zenodo deposit ─► add the DOI (new commit; the tag is never moved)
```

The rehearsal and production are **separate runs** because the two environments accept
different refs: `testpypi` only `main`, `pypi` only `v*` tags. Production never rebuilds. It
downloads the rehearsal run's artifacts (kept 90 days) and refuses unless:
- their hashes match those recorded at build time;
- TestPyPI serves exactly those files.

What PyPI gets is therefore byte-for-byte what was rehearsed.

**Dependency locks.** The release page also gets `pylock.nodus-<version>-py3NN.toml` for each
supported Python, and `PYLOCK-SHA256SUMS` ([deploy.md](../deploy.md#the-lock-files)). They are
made only after PyPI serves the release, by `pip lock "nodus==<version>"` under each Python:
before that no index has the files, and a lock of a local wheel records no index URL. The
`locks` job checks each against PyPI (`release_check.py lock-verify --pypi`), installs from it
with pipx 1.20 as an administrator would and checks that one wrong hash installs nothing
(`lock-smoke`); `locks-attest` then signs their provenance, and the draft carries them. The
rehearsal runs the same lock procedure with the candidate wheel (`--find-links dist`), so a
problem shows before anything is uploaded. Locks are release assets, never PyPI files.

## Checklist

### 1. Prepare the release commit (a normal reviewed change to `main`)

- [ ] `CHANGELOG.md`: the top section is `## X.Y.Z` (drop `(unreleased)`), complete, breaking
      changes first.
- [ ] `src/nodus/__init__.py`: `__version__ = "X.Y.Z"`. Update the version in the `man/nodus.1`
      header, the README status line and `CITATION.cff` to match.
- [ ] `docs/install.md`: the release-phase table names the right version and phase.
- [ ] `README.md`: the install commands pin `nodus==X.Y.Z`, and the PyPI badge names the version.
  Shields' dynamic PyPI badge shows only the newest stable version, so a pre-release uses a static
  badge linking to its own page:
  `<a href="https://pypi.org/project/nodus/X.Y.Z/"><img src="https://img.shields.io/badge/PyPI-X.Y.Z%20%28alpha%29-blue" alt="PyPI X.Y.Z (alpha)"/></a>`
  (`beta`, `release%20candidate` for b and rc). A final release restores the dynamic badge,
  `<a href="https://pypi.org/project/nodus/"><img src="https://img.shields.io/pypi/v/nodus" alt="PyPI"/></a>`.
  The release check enforces both. After pushing, open the rendered README and check the badge
  and where it links.
- [ ] `CODE_OF_CONDUCT.md` has a real contact (the release check refuses the placeholder).
- [ ] Check locally:

  ```bash
  python tools/release_check.py source --main-ref origin/main
  python -m pytest -q && ruff check src tests tools
  python tools/check_dist.py --python python3.10 --python python3.14 \
      --legacy-wheel nodus-0.1.1-py3-none-any.whl --previous-wheel <previous 0.2 wheel>
  ```

  With `--previous-wheel`, it also runs the mixed-version experiment (both versions on one
  store, both tiers, then rollback). A "newer job schema" check marked `untested` means the
  previous version predates the guard: retire it before a release that raises the job schema.
- [ ] Push to `main` and wait for CI to pass on 3.10–3.14.

### 2. Dry run (optional, uploads nothing)

Actions → Release → Run workflow, on `main`, with "Upload to TestPyPI" **unticked**. It builds,
checks and installs the candidate, then stops.

### 3. TestPyPI rehearsal

- [ ] Actions → Release → Run workflow, on `main`, with "Upload to TestPyPI" **ticked**.
- [ ] Check the "Candidate" jobs, then approve the `testpypi` deployment.
- [ ] The "TestPyPI: serves exactly the candidate" job passes.
- [ ] Optionally install it yourself, in a throw-away venv:

  ```bash
  python -m venv /tmp/t && /tmp/t/bin/pip install --no-deps --index-url https://test.pypi.org/simple/ nodus==X.Y.Z
  /tmp/t/bin/pip install textual && /tmp/t/bin/nodus --version
  ```
- [ ] Note the run's commit SHA. The tag must point at that commit.

### 4. Production

- [ ] Tag the rehearsed commit and push the tag. Annotated tags are preferred.

  ```bash
  git tag -a vX.Y.Z <rehearsed SHA> -m "nodus X.Y.Z"
  git push origin vX.Y.Z
  ```
- [ ] The "Release: validate the tag" job passes. It checks:
  - the tag matches the version;
  - the commit is on `main`;
  - the rehearsal exists;
  - the hashes match;
  - PyPI has nothing conflicting.
- [ ] Approve the `pypi` deployment.
- [ ] "PyPI: serves exactly the candidate" passes on 3.10 and 3.14. The draft release exists.

### 5. GitHub Release and Zenodo (permanent)

- [ ] Review the draft: title, notes (taken from the changelog, plus the SHA-256 of every file),
      the attached wheel, sdist, `SHA256SUMS`, the five `pylock.*.toml` and `PYLOCK-SHA256SUMS`,
      and the "pre-release" flag (set automatically for a/b/rc; a final release has none, and is
      published with `--latest`).
- [ ] `gh attestation verify <one lock> --repo manuelblancovalentin/nodus` passes.
- [ ] Check `CITATION.cff` on the tagged commit (authors, title, version). Zenodo builds the
      deposit metadata from it.
- [ ] Publish the draft. Zenodo archives it within minutes.
- [ ] Follow [After Zenodo](#after-zenodo-doi-and-citation).

## Failures and retries

| What failed | What to do |
|---|---|
| Any check before an upload | Fix it on `main` (a new commit), then start again from step 2. Nothing was published. |
| Signing or uploading, for a moment (Sigstore's log answering 500, a network error) | Nothing to do: the publish step tries three times, 90 s and then 5 minutes apart. If all three fail, re-run the failed job. |
| An upload, partway | Re-run the failed jobs of the same run. The pre-check sees which files are already there with the same hashes, and `skip-existing` uploads only the rest. A file with other hashes stops the run. |
| Verification after an upload (index slow) | Re-run the failed job. It waits up to 15 minutes for the index's JSON API, and up to 5 minutes for the install to find the version. |
| A wrong file is on an index | It can't be replaced. Yank it on PyPI if it is harmful, and release a new version number. |
| The tag points at the wrong commit, before the `pypi` approval | Reject the deployment, then delete the tag (`git push origin :refs/tags/vX.Y.Z`) and create it again. Nothing was published. |
| The tag points at the wrong commit, after publication | Never move it. Release a new version. |
| The rehearsal's artifacts expired (90 days) | Do a new rehearsal. Its new build has different hashes, so TestPyPI will refuse it for the same version: use a new version number. |

**A version is never reused.** The release check refuses a version that an index already has
with different files. PyPI also refuses forever any filename it ever had, even after deletion.

**Not covered by automation:** GitHub doesn't stop a maintainer from moving a tag. To prevent
that, add a tag ruleset for `v*` that blocks updates and deletions (Settings → Rules). That is an
owner decision.

## After Zenodo: DOI and citation

Zenodo gives two DOIs:
- a **concept DOI**, which always resolves to the newest version;
- a **version DOI** for this release.

Don't invent either: copy them from the Zenodo record. Then, in a **new commit on `main`** (never
by moving or re-creating a tag):

1. Add the DOI badge near the top of `README.md`:

   ```markdown
   [![DOI](https://zenodo.org/badge/DOI/<CONCEPT-DOI>.svg)](https://doi.org/<CONCEPT-DOI>)
   ```
2. Add to `CITATION.cff`:

   ```yaml
   doi: <CONCEPT-DOI>
   identifiers:
     - type: doi
       value: <CONCEPT-DOI>
       description: All versions (concept DOI)
     - type: doi
       value: <VERSION-DOI>
       description: nodus X.Y.Z
   ```

   Then remove the `assert "doi" not in cff` line in `tests/test_release.py`.
3. Add the version DOI to the release's notes on GitHub. Editing a published release's text
   doesn't change its tag or create a new deposit.
4. Add the DOI to the website's citation page (see `docs/site/HANDOFF.md`).

**Metadata precedence:** Zenodo uses `.zenodo.json` if the repository has one, and otherwise
`CITATION.cff`. nodus keeps only `CITATION.cff`, and the release check refuses a `.zenodo.json`,
so there is one source.
