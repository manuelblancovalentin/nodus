# Confidentiality: what each mode hides, from whom

nodus is often used beside blinded experiments: a person or an agent operates the jobs, and must
not see results before the experiment is unblinded. nodus can help keep results out of what that
operator sees and out of what nodus stores. It is **not** an access-control system, and it cannot
hide anything from the account that runs the work.

## Threat model

**Protected against:** accidental disclosure to an operator who uses nodus to look at the work
(the CLI, its JSON output, the panel, notifications, the Python API), including an AI agent given
only nodus commands, and disclosure through what nodus keeps in its store (for example a store
copied into a bug report or shown on a screen).

**Not protected against:**
- **The account that runs the work.** It can read `/proc/PID/cmdline`, `/proc/PID/cwd`, the
  process's own files, its logs and its results directly, whatever nodus does. On most Linux
  systems **other users** can read any process's command line too (unless `/proc` is mounted with
  `hidepid`).
- **Anyone who can read the store** (the account owner, an administrator): the store is ordinary
  files, unencrypted, in the owner's home directory.
- **Side channels**: timing, CPU and memory use, progress counts, a job ending early. A job that
  stops after 2 minutes instead of 2 hours tells something about its result; nodus shows times
  and usage in every mode.
- **Names you choose**: project, scope, job names, tags, milestone names. nodus shows them in
  every mode except `nodus blinded`. Don't put a result or an arm in a name.

## The four modes

| | Read-only | No logs | Progress-only | Blind observation |
|---|---|---|---|---|
| How | `--read-only`, `NODUS_READ_ONLY=1` | `--no-logs`, `NODUS_NO_LOGS=1` (viewing); `adopt --no-log` (recording) | `--progress-only`, `NODUS_PROGRESS_ONLY=1` | `adopt --blind` |
| When it applies | while viewing | viewing / when adopting | while viewing | when adopting: what is **recorded** |
| Affects execution? | never (refuses submit, cancel, rerun, ...) | no | never (implies read-only) | no (observation never affects the process) |
| Job output (logs) | shown | `--no-logs`: never opened; `--no-log`: never found, linked, read or its path stored | never opened | never found, linked, read or stored |
| Command line, working directory | shown | shown | hidden in every view, **still stored** | **not stored** |
| Git details (repository, branch, commit) | shown | shown | hidden, still stored | not stored |
| Evidence lines, completion and log paths | shown | shown | hidden, still stored | completion path stored (nodus needs it); not in notifications |
| Progress messages and step names | shown | shown | messages hidden; step names shown | not stored (numbers only) |
| Live command lines of a job's processes (panel) | shown | shown | hidden | hidden only in progress-only; the process itself still shows them in `/proc` |
| Names, tags, states, exit codes, times, usage, progress numbers | shown | shown | shown | stored and shown |

`nodus blinded` is a separate, stricter **view**: it reads an allowlist of files (opaque id,
liveness, times, progress numbers, usage) and shows nothing else, not even names or states.

### Read-only

Inspection cannot affect execution: no admission, launch, cancel, rerun, priority, archive,
resolve, submit, slot or resource change, no progress record. Status is still computed and the
index (a cache) kept current. It hides nothing.

### Log suppression

Two different things:
- `--no-logs` (viewing): no command and no panel refresh opens any job's `output.log`.
- `adopt --no-log` (recording, observed processes): nodus never looks at where the process writes
  its stdout and stderr, never stores that path, never links the file into the store, and never
  reads it (so `--progress-from tqdm` and `--progress-regex`, which read the log, are refused;
  `--progress-file` works). `nodus logs` shows a notice. Later attempts of the job keep it.

Neither hides the command line or the working directory. Supplying an empty file with `--log` is
not a way to suppress logs (the process's stdout path is still recorded); use `--no-log`.

### Progress-only inspection

For an operator who must follow progress without seeing results. Every view (CLI text and JSON,
the panel, notifications in JSON) replaces the fields that can carry a result with
`(hidden: progress-only)`: commands and arguments, working directories, git details,
environments, evidence lines, completion, log and output paths, progress messages, and the live
command lines of a job's processes. It is a **display** mode: the store still holds all of it, and
the hidden fields are a fixed list (`nodus.policy.REDACTED_KEYS`), not an allowlist.

### Blind observation (metadata minimization)

`nodus adopt PID --blind -p PROJECT -n NAME [--completion-file F] [--progress-file F]` records
only what observation needs:
- **Stored:** the process identity (PID, start time, host, boot id), its parent PID, times,
  sampled usage, the project, name and tags you give, the paths of the completion and progress
  files you give (the watcher reads them), progress **numbers**, and the completion record's
  outcome.
- **Not stored:** the command line, the working directory, git details, the stdout/stderr path,
  the log, progress step names and messages, and the completion path in notifications.
- The project must be given (the default comes from the working directory). It applies to the
  job's later attempts; a job that already recorded commands cannot become blind.

Keep the paths you give out of sensitive directories: they are recorded.

### A project's default: `nodus project set`

`nodus project set PROJECT --observe blind` (or `no-log`) makes that the floor for every `adopt`
into the project, so nobody has to remember the flag:
- `adopt -p PROJECT PID` acts as `--blind` (or `--no-log`). A stricter flag still works; `--log`,
  and log-reading progress on a no-log project, are refused, naming the setting.
- Adopting without `-p` into such a project is refused. A blind record is never inferred from a
  process's directory.
- A job adopted before the project became blind cannot take a blind attempt: adopt into a new job.
- Weakening the setting (`--observe normal`) is a change kept in its history (`nodus project show
  PROJECT`), and affects only later adoptions.
- `adopt --dry-run` names the setting it applied.

The setting lives in the store (`projects.json`). **nodus 0.2.0a4 and earlier ignore it**, so on a
store shared with an older nodus, an `adopt` by that version records everything. Upgrade every
nodus that writes to the store before relying on it. From 0.2.0a5, each attempt records the nodus
version that started it (`intent.json`), so such adoptions can be found afterwards.

## Checked by tests

`tests/test_confidentiality.py` and `tests/test_no_log.py` put synthetic markers in a process's
arguments, directory name, git branch, output and output file name, progress step names and
messages, and environment. They search the whole store byte for byte and every view (`show`, `ls`,
`tree`, `wait`, `stats`, `slots`, `resource`, `doctor`, `observations`, `notify`, `blinded`, the
panel, text and JSON), and check that each search finds the markers when the mode is off.
