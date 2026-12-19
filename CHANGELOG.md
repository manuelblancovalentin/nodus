# Changelog

## 0.3.0

Delays and evidence in conditions, being told when work ends, automatic archiving, a panel with
stats and stores views and a recap of what ended while you were away, and a command to set up AI
agents. The store format is unchanged (schema 1): 0.2.0 and 0.3.0 can share a store, and rolling
back needs no restore. Jobs that use the new condition terms need 0.3.0 (see below).

### Changed behaviour

- **Finished jobs are archived automatically** (new default): succeeded, cancelled and skipped
  jobs 3 days after they end, failed ones after 14. Archived jobs are hidden, never deleted
  (`ls --archived`, `nodus archive --undo`). **The first nodus 0.3.0 command on a store archives
  its old finished jobs.** To keep everything listed, run `nodus archive --auto off` once (with
  0.3.0) before anything else, or set a longer policy (`--auto succeeded=30d,failed=90d`).
- **Jobs whose condition uses `delay()`, `check()`, `exists()` or `cancelled()` are written with
  job schema 3.** 0.2.0 leaves them `held` rather than starting them (tested with the published
  0.2.0), but its `show`, `tree` and panel fail on such a condition. Upgrade every nodus used on a
  store before using these terms. Other jobs are unchanged.
- **Textual 0.86 or later is required** (was 0.80): older versions moved the log back to its first
  column on every new line.

### Conditions

- **`delay(E, "D")`**: true once E has been true for D (`90s`, `5m`, `1h30m`, `2 days`, `01:30:00`).
  `after("2026-12-18 16:30") || delay(ok(a) && ok(b), "1m")` starts at 16:30 or one minute after
  both succeed, whichever comes first. Python: `nodus.delay(cond, "1m")`.
  - Nothing sleeps and no slot is used: nodus wakes itself at the deadline (a systemd timer, or the
    next nodus command without systemd).
  - Each delay keeps its own clock, recorded in the job's events (`delay_started`, `delay_reset`),
    so a restart continues the countdown. A missed deadline is caught up at the next tick, never
    skipped, and the lateness is recorded.
  - Delays combine like any other term: under `&&` the last to finish decides, under `||` the
    first; two delays on the same job keep separate clocks; nested delays add up. If E stops being
    true first (a dependency that is rerun), the clock starts again. A dependency that fails or is
    cancelled makes the delayed job `dependency_failed`, as without a delay.
  - `show`, `tree` and the panel print the time left. When a conditioned job starts, its events
    record which parts of the condition were true (`condition_met`), and `show` prints it as
    "started on".
- A condition this version cannot read (from a newer nodus) is shown as written instead of failing.

### Evidence and cancellation in conditions

- **`check(J, "verified")`**: true when job J recorded that named check as passed (`nodus progress
  --check verified --result pass`, or `nodus.check()`), false when it failed or J ended without it.
- **`exists("/abs/path/VERIFIED")`**: true while a regular file is there; never false, so a missing
  marker never rules a job out. Nothing reads the file. While a job waits on one, nodus looks again
  every minute (one timer, not one per tick). The path is hidden in `--progress-only` and blinded
  views. Publish markers atomically (write elsewhere, then rename).
- **`cancelled(J)`**: true when J was cancelled, for clean-up jobs.
- **`nodus cancel --dependents JOB`** also cancels every job not yet started whose condition names
  JOB, down the chain. (A job waiting on `ok(JOB)` was already never started after a cancellation;
  `done(JOB)` counts a cancellation as an end, and an `||` fallback such as `after()` still runs.)

### Being told that work ended

- **`nodus wait --tree JOB`** also waits for everything downstream of JOB (jobs whose condition
  names it, transitively); **`--any`** returns when the first of the jobs ends, with its exit code.
  Agents run `nodus wait` as a background command and are woken when it returns.
- **`submit --on-end CMD`**: when the job ends, however it ends, CMD runs once as a job of its own
  (`NAME.on-end`, no slot), with `$NODUS_ENDED_JOB` set.
- **The panel's bell**: `nodus watch --bell`, or `b`, rings the terminal bell when a job ends and
  says which.

### Archiving and stores

- **Finished jobs are archived automatically**, by age: succeeded, cancelled and skipped jobs 3
  days after they end, failed ones after 14. Archived jobs are only hidden (`ls --archived`,
  `nodus archive --undo`). Any nodus command or panel applies the policy, at most once an hour,
  never in read-only mode. `nodus archive --auto` shows it; `--auto succeeded=1d,failed=4w`,
  `--auto default` and `--auto off` change it per store; `--now` applies it at once.
- **`nodus stores`** lists the stores you have used from the command line, current first, with job
  counts and last use; `--projects` per project; `--forget PATH`. Only paths and times are kept, in
  `$XDG_STATE_HOME/nodus-stores.json`.

### The panel

- **While you were away**: on opening, a summary of what ended since the panel was last open
  (✅ completed, ❌ failed or stopped, 🔵 running); any key closes it. `nodus recap` prints it
  (`--since 8h`, `--json`).
- **Views**: `2` the stats (histograms per project, tag, name or day; `m` metric, `g` grouping),
  `3` the stores you have used with their projects, `1` back to the jobs.
- **Long names** are cut in the middle so their end stays visible; the row under the mouse or the
  cursor scrolls its full name, with a tooltip.
- **Text selection** in the log (drag; `Ctrl+C` copies), as in the details; `c` copies the
  selected job's reference.
- **The log keeps its horizontal scroll** as lines arrive. (Textual before 0.86 moved it back to
  the first column on every line; nodus now requires 0.86 or later.)

### Stats

- **`nodus stats --hist METRIC`**: histograms of finished jobs per group (`--by project|tag|name|
  day|state|all`): `wall` run time, `cpu` CPU time, `mem` peak memory, `eff` CPU efficiency,
  `wait` queue wait, `outcome` with the success rate. `--json` gives the bins and counts.

### Agents and documentation

- **`nodus agents install`** copies the agent skills where an agent finds them (Claude Code:
  `~/.claude/skills`; `--project-dir DIR`, `--dir PATH`), replacing only `nodus-*` skills;
  `--dry-run`. **`nodus agents snippet`** prints the rules for a project's AGENTS.md or
  CLAUDE.md; `nodus agents path` where the skills are.
- **docs/agents.md**: how agents should use nodus (submit, chain, be woken by `nodus wait` in the
  background, JSON, what not to touch), how they ask for features, and what nodus promises them.
- **The README is short** (install, agents, quick start, a tour); every feature is documented in
  **docs/guide.md**, which the website's pages now come from.

## 0.2.0

The first stable release of the rewrite. It is the 0.2.0a5 code under the version, classifiers and
install instructions of a final release; everything the four alphas added (0.2.0a2 to 0.2.0a5, below) is in it.
Nothing about the store, the jobs or the commands changed since 0.2.0a5: 0.2.0a5 and 0.2.0 share a
store, and rolling back is a switch, with no restore.

### Changed behaviour

- **`pip install nodus`, `pipx install nodus` and `uv tool install nodus` now install 0.2**, where
  until now they selected the unrelated legacy 0.1.1 (a final release is what an unpinned install
  picks). An environment whose scripts still use the legacy 0.1.x must pin `nodus==0.1.1`.
  nodus never reads or changes the legacy `~/.nodus` data.
- **PyPI's project page shows this README and these docs**, not the legacy ones.
- **The compatibility promise starts** ([docs/compatibility.md](docs/compatibility.md)): 0.2.x makes
  no breaking changes to the CLI, the `--json` keys, the Python API or the store format;
  deprecations warn for at least one minor release before anything is removed. (The alphas
  promised nothing.)
- The development-status classifier is *Beta*, not *Alpha*.

## 0.2.0a5

All twelve points users and agents raised after 0.2.0a4: resource limits for a job's whole tree,
blind-by-default projects, progress and named checks in JSON, finding jobs by name, and smaller
fixes. The store format is unchanged (schema 1): 0.2.0a4 and 0.2.0a5 can share a store, and
rolling back to 0.2.0a4 needs no restore.
0.2.0a4 ignores the new `also_logs` key, `check` lines in progress files, an observation's
`sample_every`, and `projects.json` (see below). A job with limits is written with job schema 2,
so 0.2.0a3 and 0.2.0a4 leave it `held` instead of starting it without its limits (tested with the
published 0.2.0a4); every other job stays schema 1. 0.2.0a2 has no such check: retire it before
using limits.

### Changed behaviour

- **ETAs wait for enough progress.** A job's ETA, and a waiting job's "can start in ~…", are shown
  only once the job is 2 % done and has run a minute; a straight line through the first moments
  gave estimates such as ~40 h for a 6 h run. The start estimate is marked as rough.
- **`submit` warns about what would fail at start**: a program not on the job's PATH, a script
  given to an interpreter that does not exist, a `--cwd` that does not exist. The job is still
  submitted (an earlier job may create them); `--strict` refuses instead.
- **On a terminal, `submit` prints the job's full reference** (`job 12 @alpha/val/b/X queued`), and
  `--json` adds `ref`. Scripts reading the bare id are unaffected.
- **A completion record's `status`** also counts `pass`/`passing` as success and `fail` as failure
  (any case). `PASS` used to end an observation as `unknown`.

### Resource limits

- **`submit --cpu-limit DUR`**: a CPU-time budget for the job's whole process tree (40h = 40
  core-hours), checked between every 1 s and 60 s and tighter as it runs out. The job ends
  `timed_out` ("CPU-time limit 40h reached (40h00m used)"). Both tiers; without systemd the figure
  is summed from `/proc`.
- **`--memory-max SIZE`** (`8G`, `512M`, `1.5T`, `50%`; swap included) and **`--cpus N`** (a count,
  `CPUQuota`), enforced by the kernel through the job's unit: systemd tier only, refused otherwise.
  A job killed by its memory limit ends `failed`, saying so; OOM kills are recorded for every
  systemd-tier job.
- **`--pin-cpus LIST`** (`0-11`, `0,2,4-7`, `all`): the job and everything it starts run only on
  those CPUs. Both tiers. The maximum for `--cpus` and `--pin-cpus` is what the machine lets you use.
- Flows (`cpu_limit`, `memory_max`, `cpus`, `pin_cpus`, also in `[defaults]`) and Python keywords.
  Reruns keep them. `show` prints them with what was used; `show --json` has `status.limits`.
  `nodus doctor` lists which limits this server enforces.
- **Durations everywhere** also take `90min`, `2 hours`, `3days`, `1 week`, `01:30:00` and Slurm's
  `1-12:00:00`; sizes take `K/M/G/T` with or without `B`/`iB`.

### Blind by default for a project

- **`nodus project set PROJECT --observe blind|no-log|normal`** (Python `nodus.set_project`): a floor
  for every `adopt` into the project. A stricter flag still works; `--log` and log-reading progress
  are refused, naming the setting; adopting without `-p` into such a project is refused; a job
  adopted before the project became blind cannot take a blind attempt. Weakening it is kept in the
  setting's history and affects only later adoptions. `adopt --dry-run` names the setting.
  `nodus project ls|show`. **0.2.0a4 and earlier ignore it**: upgrade every nodus that writes to
  the store.
- Each attempt's `intent.json` records the `nodus_version` that started it.

### Finding jobs

- Every command that takes a job (`show`, `tree`, `logs`, `wait`, `cancel`, `rerun`, `resolve`,
  `priority`, `archive`, `unobserve`) accepts `-p PROJECT` and `-s SCOPE` to look names up.
- `show`, `tree`, `logs` and `wait` also accept a name found nowhere but one place in the store, and
  say which job it is. Commands that change a job never guess.

### Progress for scripts, and named checks

- **`show --json` and `ls --json` carry a `progress` record**: `fraction`, `phase` (the current
  milestone), `done`, `total`, `message`, `updated_at`, `eta_s`, `milestones` and `checks` (null
  when the job reported none). Redacted like the text in `--progress-only`.
- **Named checks**: `nodus progress --check case1 --result pass|fail|skip|WORD [-m NOTE]`,
  `nodus.check("case1", True)`, or a `{"check": ..., "result": ...}` line. `show` and the panel
  list them beside the job's state ("3 passed, 1 failed"), also when the job then fails.

### Other

- **`submit --also-log FILE`** (repeatable; flows: `also_log`): another file the job writes its
  output to, such as a tool's own log. `nodus logs JOB --file 1` reads it (`-f` waits for it to
  appear), `--all` prints every log with headers, and `show` lists them.
- **Durations everywhere**: `wait --timeout` and `--grace` take `90`, `90s`, `15m`, `2h` (a bare
  number is still seconds). `wait --timeout 120m` was refused.
- **`adopt --sample-every DUR`** (1 s to 1 h; Python `sample_every=`): the interval between usage
  samples of an observed tree, kept for later attempts. Slower costs less on runs that last days.
- `release.yml`: each upload tries three times (Sigstore's log failed briefly twice during
  0.2.0a4), and the TestPyPI install check waits for the index.

## 0.2.0a4

Confidentiality and the cost of observation, from a field trial beside a blinded scientific
campaign, plus a reworked panel. The store and job formats are unchanged (schema 1): 0.2.0a3 and
0.2.0a4 can share a store, and rolling back to 0.2.0a3 needs no restore (0.2.0a3 ignores the new
`no_log` and `blind` keys, `completion.json` and managed jobs' `usage.json`).

### Changed behaviour

- **`--progress-only` hides more.** It hid only progress messages; it now also hides commands and
  their arguments, working directories, git details, environments, evidence lines and log and
  completion paths, in every view (CLI text and JSON, notifications, the panel), as
  `(hidden: progress-only)`. Scripts that parse `--progress-only ... --json` see that value in
  those fields. Names, tags, states, exit codes, timings, progress numbers and usage are shown as
  before.
- **A ready job held back for a newer nodus is shown as `held`**, not `queued` (which means
  waiting for a slot or resource). Its state is still `waiting`.
- **`nodus doctor` no longer exits 1 when pidfds are missing**: nodus works without them.

### Confidentiality

- **`nodus adopt --no-log`**: nodus never looks for, links or reads an observed process's stdout
  and stderr, and does not store their path. Log-reading progress (`--progress-from tqdm`,
  `--progress-regex`) is refused with it; `--progress-file` works. It applies to the job's later
  attempts. Before, the only way was an empty `--log` file, which still recorded the original
  stdout path.
- **`nodus adopt --blind`** minimizes what is recorded: no command line, working directory, git
  details or log, only numbers from a progress file (no step names or messages), and no
  completion path in notifications. It needs an explicit project.
- **New page, `docs/confidentiality.md`**: the threat model (nodus hides nothing from the account
  that runs the work, or from other users able to read `/proc`) and exactly what read-only,
  no-logs, progress-only, blind observation and `nodus blinded` cover. Tests put synthetic markers
  in every channel and search the whole store and every view for them.

### Fixes

- **A completion record written long after an observed process ended could settle it.** An ended
  observation kept re-reading its record path, so a later run writing the same path decided the
  old attempt's outcome. A late record is now accepted for 10 minutes after the end; the outcome
  is then kept (`completion.json` in the attempt), so a later rewrite cannot change it, and the
  evidence says how late it was. Records written later are taken to be another run's, and `show`
  says so.
- **With an `attempt_id` mapping, the record's own id decides** whatever the file times, so clock
  differences on NFS no longer lose or accept the wrong record. The docs recommend NTP otherwise.
- **`nodus blinded` showed CPU as unavailable for every ended managed job.** Their accounting was
  only in the outcome record, which the blinded view never opens. The supervisor now also writes
  the CPU time and peak memory, as numbers only, to `usage.json`.
- **`nodus doctor` blamed "Python < 3.9 or old kernel" for missing pidfds**, on an interpreter
  simply built without `os.pidfd_open`. It now names the cause: the interpreter's build, a kernel
  older than 5.3, or a sandbox.
- **`show --json` now says why a ready job is not starting** (`status.waiting`, `status.queue`), as
  the text `show` does.

### Cost

- **Observation no longer scans all of `/proc` every 2 s.** Each watcher read every process on
  the machine to find the observed tree, so its cost grew with the machine's process count: about
  2% of a core per observation with 3,600 processes, 2–3 cores for 100 observations. It now
  follows the kernel's `children` files from the observed process (falling back to the full scan
  where they are missing), re-reads the list of other observations only when it changes, wakes
  four times less often, and stops flushing its usage snapshot to disk every sample (the final
  one is still flushed). Measured: under 0.01% of a core per single-process observation and about
  0.05% for a 21-process tree, whatever the machine's size; disk writes from 59 KB/s to 3 KB/s
  per observation on btrfs.
- **`nodus progress VALUE [--step S] [-m M]` inside a job is about 3× cheaper** (12 ms instead of
  37 ms): a standard-library path writes the same line without importing nodus. Other forms run
  the full command as before. For frequent reports, `nodus.progress()` or a line appended to
  `$NODUS_PROGRESS` cost microseconds (README, "Progress and milestones").
- `tools/bench_watchers.py` and `tools/bench_progress.py` measure both on a server.

### Panel

- **Resizable panes**: drag the bar under the jobs table or the one between Details and the job
  tabs (or `K`/`J`, `H`/`L`; `=` restores the defaults).
- **A flat list** (`v`): one row per job, named by its full reference (`@project/scope/name`).
- **Sorting by column**: click a header (again to reverse; `s`/`S` and `o` from the keyboard). It
  sorts by real values with empty ones last, within each group in the tree.
- View, sort, sizes and selection survive the refresh.

### Agent skills

- **New skill, `nodus-scheduling`**: slots, priorities, queued and held jobs, resources, submit
  options, the job's environment, progress reporting and blinded viewing, split from `nodus-jobs`
  so every skill stays within the 800 words an agent's collection loads (a test checks it).
- Each skill ships a `smoke.sh` and `golden.jsonl` (contributed by the Kona deployment), run by the
  test suite on both tiers.
- `nodus progress` exits 2 outside a job; the skills and README said the helpers do nothing there,
  which is true only of the Python helpers. They now say so.

### Release and deployment

- `tools/check_dist.py --previous-wheel` also runs the previous and new versions side by side on
  one store, on both tiers, then rolls back.
- The release workflow's published locks retry while PyPI's index is still catching up.
- `docs/deploy.md`: `gh attestation verify` needs a recent GitHub CLI; the other checks work
  without it.

## 0.2.0a3

Correctness, packaging and deployment fixes for installing nodus for every user of a server. No new
scheduling features. The store and job formats are unchanged (schema 1): 0.2.0a2 and 0.2.0a3 can
share a store, and rolling back to 0.2.0a2 needs no restore.

### Fixes

- **Panel: closing could act on a store it no longer showed.** Its two refresh timers could fire
  while the screen was being torn down: a refresh then failed on a widget already removed, and,
  worse, a confirmation answered as the panel closed could still cancel a job. The panel now stops
  its timers before it closes, and every refresh, handler and dialog callback does nothing once
  closing has begun. No exception is silenced: a widget missing while the panel runs is still an
  error.
- **Tier A: a job that failed to start left a failed unit behind**, and `systemctl --user` reported
  the user manager `degraded` until `reset-failed`. Job units and wake-up timers are now unloaded
  when they end (`--collect`).
- **Panel: a flow's task count included jobs that only depend on it** (`sweep (7 tasks)` for 6),
  and detail labels ran into their values (`succeeded7`).
- **`adopt --scan` suggested an option that no longer exists** (`--success-if`). It now suggests
  `--completion-file`.
- **`nodus resource` now says that its counts cover the caller's own jobs**: resources belong to
  each user's store and are not shared between users.

### Running the right code

- **The `nodus` command now runs isolated from the caller's Python settings** (`python -I`): a
  `PYTHONPATH` holding another nodus (an old checkout, the legacy 0.1.x) or another `rich` or
  `textual` can no longer replace the installed code. Before, only launchers that ignore the
  environment protected it (pipx usually writes one; pip and uv do not).
  Jobs still get the caller's whole environment, `PYTHONPATH` included. A `pip install --user`
  copy keeps working.
- **A version never starts a job written with a newer job schema.** The job waits, with a reason,
  for a version that understands it. This makes future format changes safe while several versions
  share a store ([compatibility.md](docs/compatibility.md#several-versions-sharing-one-store)).
- **`rerun` warns when the active software environment differs from the submission's**
  (`VIRTUAL_ENV`, `CONDA_PREFIX`, environment modules' `LOADEDMODULES`): a rerun runs in the shell
  of whoever asks, and could otherwise succeed with other tools. `LOADEDMODULES` is now recorded at
  submission, with the other allow-listed variables.

### Packaging and deployment

- **The wheel includes the tldr page and the agent skills**, next to the man page
  (`share/nodus/tldr/`, `share/nodus/skills/`). `nodus paths` prints where an installation put
  them, and its interpreter, package and store.
- **A fifth agent skill, `nodus-observe`**, for watching processes nodus did not start; the
  `nodus-jobs` skill is shorter and says how to work on a shared server.
- **Dependency locks.** Each release from this one attaches `pylock.nodus-<version>-py3NN.toml`,
  one per supported Python: nodus and every dependency as one wheel with its SHA-256 hash, made
  from what PyPI serves, checked against PyPI, installed with pipx 1.20 in the release workflow,
  and attested.
- **Three documented installation profiles**: personal pipx, one global pipx installation, and
  managed servers with versions side by side, installed from the lock, pinned, and made the
  default by an atomic link switch ([deploy.md](docs/deploy.md)), each with its upgrade and
  rollback. `tools/install_system_wide.sh` is removed: pipx covers what it did and also locks the
  dependencies.

### Documentation

- **Linger**: on systemd machines only linger keeps jobs running after logout;
  `KillUserProcesses=no` does not. Users can usually enable it themselves (`loginctl
  enable-linger`). `doctor`, the quick start, install and troubleshooting guides now say so.
- **Several versions sharing one store**: what is guaranteed for running and waiting jobs,
  observations, notifications and rollback ([compatibility.md](docs/compatibility.md)).
- Shell progress lines use `"${NODUS_PROGRESS:-/dev/null}"`, harmless outside nodus. The design
  notes' flow-state rules now match the code (a dependency-failed task fails the flow). A
  cancelled job's wake-up timer is documented as harmless.

## 0.2.0a2

The first public alpha of the rewrite.

### Passive observation: kept apart from execution (changes `adopt` from 0.2.0a1)

- **No execution links.** Observed jobs can no longer be dependencies. `--after`, `--when`, flow
  files and Python conditions refuse them, and so does the store whatever the caller.
- **Removed adopt options.** `adopt` no longer takes `--after`, `--after-any`, `--after-start`,
  `--when` or `--slots`. It claims no slots or resources.
- **Registration starts nothing.** Registering never runs an admission tick, and the watcher no
  longer ticks when the observation ends. `priority` refuses observed jobs.
- **`--success-if` removed.** A check run by nodus is not evidence from the owning system. Use a
  completion record.
- **A vanished process only ends the observation** (`unknown`, termination `observation_ended`).
  Completion records understand more statuses:
  - checkpoint stops (`checkpoint`, `preempted`, `capped`…: `unknown`, termination `checkpoint`);
  - pending retries (`retry`, `requeued`…).

  A status word wins over an exit code. An `attempt_id` mapping ties a record to one attempt. A
  record that lands after the process ended still settles the job.
- **Logical jobs:** `--external-id` and `--external-attempt` take the project's own ids. A later
  PID with the same external id becomes the next attempt, and a duplicate attempt id is refused.
- **New commands:** `nodus observations` lists observed jobs, and `show` separates ancestry,
  logical grouping and dependencies (always none). Python: `nodus.observations()`,
  `Job.observation`, `nodus.unobserve()`.
- **Accounting:**
  - an observed process's CPU is its own time, summed over the processes seen;
  - a child with its own observation is excluded from its parent's total;
  - accounting is marked `partial`, or `unavailable` (not zero) when it could not be sampled.
- **`nodus blinded` / `nodus.blinded_view()`:** an allowlist view (opaque ids, neutral liveness,
  timestamps, numeric progress, resource use). It reads an allowlist of files and changes nothing.
  Every job now gets an opaque public id (`public.json`).
- **Local notifications** (`nodus notify`): opt-in per store, durable ids derived from the fact,
  exclusive-create deduplication, explicit acknowledgement, neutral events for blinded projects.
  Nothing is sent anywhere.

### Shared machines

- **A store's index can't be taken over by another user.** With the store on a network filesystem,
  the index lives in `/var/tmp/nodus-<uid>/`. nodus now creates that directory private and
  refuses to use it unless it is a real directory, owned by the user, that nobody else can write.
  Before, another user who created it first could have swapped the lock file or index for
  symlinks. `NODUS_INDEX_DIR` names a private local directory instead.
- A new store directory is created private (mode 0700). Existing stores keep their permissions.

### Project and release infrastructure

- **Releases:** `.github/workflows/release.yml`, with PyPI Trusted Publishing.
  - A manual TestPyPI rehearsal from `main` builds and checks the candidate once.
  - A `v*` tag promotes those exact files to PyPI, after approval, and creates a draft GitHub
    release.
  - `tools/release_check.py` validates versions, history, hashes and the index state. It refuses
    reusing a version.
  - Runbook: `docs/maintainers/releasing.md`.
- **Citation:** `CITATION.cff`, the single metadata source for Zenodo.
- **Community files:** `CONTRIBUTING.md`, `CODE_OF_CONDUCT.md`, `SECURITY.md`, issue forms and a pull
  request template.
- **Documentation:**
  - new pages: overview, quick start (executed by the tests), states and recovery, observation,
    notifications, examples, comparison, troubleshooting, compatibility policy, citation;
  - generated CLI and Python references (`tools/gen_reference.py`);
  - a versioned website bundle (`tools/export_docs.py`, see `docs/site/HANDOFF.md`).
- CI pins its actions to commit SHAs, with read-only permissions.

### Packaging and installation

- The version is set only in `nodus/__init__.py`. The packaging reads it from there, and a test
  checks that the man page, README and changelog agree with it.
- **Linux only, enforced.** On another system every command and the Python API refuse with
  `UnsupportedPlatformError` before any store is created or changed. `--version`, `--help` and
  `doctor` still work and explain the requirements.
- **Store compatibility.** New stores record the version that created them. A store written with a
  newer schema is refused (`StoreVersionError`) and left unchanged, never misread.
- `nodus doctor` adds:
  - this installation's package and interpreter;
  - every `nodus` on PATH, with a warning when the first one is another installation;
  - legacy 0.1.x data in `~/.nodus`, reported and never touched;
  - the store schema and who created it;
  - active jobs, with a warning against upgrading in place.
- Metadata changes:
  - a new description;
  - classifiers for Python 3.10–3.14;
  - Documentation, Changelog and Source URLs;
  - `py.typed`;
  - absolute links in the README, so they work on PyPI;
  - an sdist without caches, agent settings or README images (203 KB instead of 2.1 MB).

  The `tui` extra is kept for old instructions.
- `docs/install.md`:
  - requirements;
  - pipx, uv tool or pip;
  - jobs keep the submitter's environment and interpreter;
  - durable install locations;
  - no in-place upgrades with active or waiting jobs;
  - store backup, compatibility checks and rollback;
  - telling this nodus from legacy 0.1.x, and preserving its data.
- `tools/check_dist.py` (Linux):
  - builds the wheel and sdist, runs `twine check --strict`, inspects their files and metadata,
    and prints SHA-256;
  - installs each artifact alone into empty environments, per Python version, and checks the CLI,
    doctor, help, man page, jobs, a flow, rerun accounting, the panel and the API on each tier;
  - checks pipx and uv tool installs, and that jobs inherit the submitter's environment;
  - optionally checks legacy and earlier-0.2 upgrades and rollbacks.

## 0.2.0a1 (never published; its changes are listed here with 0.2.0a2's)

### Added

- **Observing processes nodus did not start** (`nodus adopt PID`, `nodus.adopt()`).
  - Strictly observational. nodus never signals, cancels, restarts, renices, reparents or limits
    the process or its descendants. `cancel` refuses it from every caller (bulk, project-wide,
    the panel, Python), `rerun` refuses it, and `unobserve` only stops watching. It takes no slots
    (`--slots N` to count it) and no resources.
  - Identity is host, boot id, PID and start time.
  - The outcome comes only from explicit evidence (`--completion-file` with an optional
    `--completion-map`; `--success-if` was removed later). Disappearing gives `unknown`, never success. So do a
    reboot and an end that nobody watched.
  - Progress comes from its log (`--progress-from tqdm`, `--progress-regex`) or from files it
    already writes (`--progress-file`: a JSON snapshot or JSONL events, with `--progress-map`).
  - `--job JOB` adds a resumed run (a new PID) as the next attempt, or watches again after the
    watcher stopped.
  - `adopt --scan` lists candidates; `--dry-run` shows what would be recorded.
- **Inherited start ETA:** a waiting job whose dependencies are running with progress shows when it
  can start (panel `~12m`, `show` `expected`).
- Read-only and progress-only modes refuse writing progress records (CLI, `progress()`, `steps()`,
  `track()`). The docs say what progress-only does not hide: commands, names, states, exit codes
  and evidence.

- **Jobs can be referred to by name everywhere an id is accepted:** conditions, `--after`, flow
  files and every command.
  - Forms: `prep`, `project::prep`, `project::scope::prep`, `flow/task`, `project::flow/task`.
  - Names are bound at submit time, with hints on typos.
  - Flow tasks can depend on jobs outside their flow.
- **Scopes** (`--scope`, `Scope(...)`): nested namespaces inside a project.
- **Progress and milestones.** Every attempt gets `$NODUS_PROGRESS`; jobs append `0.42`, `3/10`,
  `train 3/10` or JSON lines (`step`, `done`, `total`, `progress`, `message`, `weight`, `steps`).
  A job without named milestones has one implicit milestone; moving to the next closes the
  current; overall progress is the weighted mean. Helpers: `nodus progress` (also `--job JOB`),
  `nodus.progress()`, `nodus.steps()`, `nodus.track()`. Flows aggregate their tasks. The panel
  shows a coloured bar and ETA per row and a bar per milestone in the details; `ls` gains a
  `PROGRESS` column and `show` the milestones. Jobs also get `$NODUS_JOB` and `$NODUS_ATTEMPT`.
- **References are paths.** `sweep/prep` (relative: from the current scope outwards),
  `@vision/sweep/prep` (absolute), `flow/task`, and `flow/task:0` or `flow/task:lr=0.1` for one run
  of a matrix task, on the command line, in conditions, in flows and in Python. Scopes are
  `/`-separated (`--scope sweep/lr`). Ambiguous paths are refused. `nodus show` prints a job's
  path, `Job.ref` returns it. The 0.2.0a0 form `project::scope::name` is still read. Project names
  can't contain `/`, `:` or `@`.
- **Named resources and time windows.** `nodus resource add NAME CAPACITY [--devices IDS --env VAR]
  [--window SPEC]... [--on-close warn|stop]`; jobs ask with `--needs NAME[=N]` (flows: `needs`).
  Admission respects capacity in priority order; devices are allocated exclusively and passed in the
  named variable and `NODUS_RESOURCE_<NAME>`; jobs wait for closed windows and start when they open;
  `--within-window` requires the time limit to fit; closing windows warn or stop running jobs (exit
  code 122). Python: `add_resource()`, `remove_resource()`, `resources()`, `submit(needs=,
  within_window=)`, `Job.alloc`.
- Scheduled ticks are deduplicated, and never recreate a store that was deleted.
- **Slot pools and priorities.** `nodus slots N [-p PROJECT]` caps how many jobs run at once,
  store-wide or per project; `-P/--priority N` orders admission (higher first, then oldest);
  `--slots N` weights a job; `nodus priority N JOB...` changes it while the job waits. No
  starvation (lower priorities can't overtake a blocked job in its pool) and no preemption. Ready
  jobs held back show as `queued`, with the reason in `show`, `ls`, `tree` and the panel. Python:
  `nodus.set_slots()`, `nodus.slots()`, `submit(priority=, slots=)`, `Job.set_priority()`,
  `Job.queue`.
- **The monitor panel**, `nodus watch` (or bare `nodus` in a terminal), modelled on the 0.1
  dashboard: a tree of projects, scopes, flows and jobs with live CPU%, memory and runtime; details
  with condition evaluation; live numbered logs; process tree; dependency graph. Cancel, rerun,
  archive, filter, fold and change priorities from the keyboard. Part of every install (Textual is
  a dependency). For a flow, the processes tab shows all its running tasks.
- `nodus archive JOB...` (and `--undo`): hide finished jobs from `ls` and the panel without deleting
  anything; `ls --archived` shows them.
- `python -m nodus`.
- A man page (`man nodus`, installed with the wheel), a tldr page, and agent skills (`skills/`) for
  running jobs, building flows, the Python API and diagnosing failures.
- Evidence now says when leftover processes were killed after the job exited.
- README demos (GIFs) recorded from a real shell and the real panel by `docs/demo/record.py`.
- **Python API:**
  - `JobManager`, `Project` and `Scope` context managers that carry defaults;
  - `Job` handles, which are their id as an int;
  - conditions built with `&`, `|`, `^` and `~`, plus `nodus.after()` and `nodus.before()`;
  - `nodus.flow()` from a dict;
  - `nodus.job()` and `nodus.jobs()` lookups.

### Changed (after an independent review of 14fcb90)

- **Reruns go through admission.** A rerun used to start at once, ignoring slot limits, flow
  `max_parallel`, resource capacity and the job's condition. It is now a request that waits
  (`waiting`) and is admitted like a new job; `cancel` withdraws it. Its condition is checked:
  if it can no longer hold (`dependency_failed`, `skipped`), the rerun is refused unless
  `--ignore-condition` (recorded). `api.rerun` returns the job's status, `Job.rerun()` its state.
- **`unknown` jobs cannot be rerun** until resolved (`nodus resolve`), so the work never runs twice.
- **Flow state:** a task that is `dependency_failed` (it could not run because a required job failed)
  now makes the flow `failed`, and a task cancelled on its own makes it `cancelled`; before, both
  counted as success. `states.flow_state` holds the full table.
- **Accounting keeps every attempt:** `nodus stats` reports cumulative and latest-attempt CPU and
  wall hours, attempts per group, and `--by flow`; `show` lists each attempt's usage and the total.
  `cpu_hours`/`wall_hours` in `stats --json` are now cumulative (`*_latest` for the old meaning).
- **Rerun provenance:** reruns record who asked, from where, and how the environment differs from the
  submission; each attempt records which environment it ran with (`intent.json`: `origin`,
  `env_source`).

### Added

- **`--read-only`, `--no-logs`, `--progress-only`** (and `NODUS_READ_ONLY`, `NODUS_NO_LOGS`,
  `NODUS_PROGRESS_ONLY`): inspection that cannot affect execution, and blinded monitoring that never
  opens job output.

### Fixed

- **Install instructions:** `pip install nodus` installs the legacy 0.1.1 from PyPI. The README now
  says so and installs from GitHub pinned to a commit (`pip install "nodus @ git+...@<COMMIT>"`).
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
- **Python API:** `nodus.submit`, `submit_flow`, `wait`, `cancel` and `status`. `import nodus` is
  side-effect free.
- **License:** MIT. Releases 0.0.x to 0.1.1 shipped an empty LICENSE file.
