# Observing processes nodus did not start

Work started outside nodus (a `nohup python train.py &` from last week, or another tool's
runner) can be **observed**. It shows up as a job in `ls`, `show` and the panel, with its progress
and resource use.

```bash
nodus adopt --scan                      # your background processes nodus does not know
nodus adopt 4242 -n train -p vision --completion-file runs/a/done.json --progress-from tqdm
nodus observations                      # list: identity, liveness, attempts, outcome
nodus show @vision/train                # inspect: ancestry, attempts, accounting
nodus unobserve @vision/train           # forget the watch; the process is not touched
```

The Python API has the same operations: `nodus.adopt()`, `nodus.observations()`,
`Job.observation`, `nodus.unobserve()`.

**Observation is kept apart from execution.** For an observed process and its descendants, nodus
never signals, cancels, suspends, restarts, retries, renices, reparents or limits anything.

- `cancel` refuses it, from any caller: one job, a bulk or project-wide cancel, the panel, Python.
- `rerun` and `priority` refuse it too.
- It claims no slots and no named resources.
- No job can depend on it: `--after`, `--when`, flow files and Python conditions refuse it.
- Registering starts nothing: no admission of queued jobs, and neither does the end of an
  observation.
- `unobserve` only removes the watch.

A small watcher runs beside the process and reads only `/proc` and files.

- **Identity.** host, boot id, PID and start time, and only your own processes. The watcher holds
  a pidfd where the kernel supports one. A reused PID is never mistaken for the process, a zombie
  or a process you cannot inspect is refused, and after a reboot the observation ends `unknown`.
- **A vanished process ends only the observation.** nodus cannot see the exit code of a process
  it did not start, and a process ending, even with exit 0, does not show that the work succeeded:
  a parent can exit 0 while its child fails. Without evidence the job ends `unknown`, and you can
  record the outcome with `nodus resolve`.
- **Outcomes come from the owning system's record.** `--completion-file done.json` names a JSON
  record its owner writes:
  - `exit_code` / `returncode`;
  - or `status`, in any case: `succeeded`, `success`, `successful`, `ok`, `completed`,
    `complete`, `done`, `finished`, `passed`, `pass`, `passing` (succeeded); `failed`, `failure`,
    `fail`, `error`, `errored`, `crashed`, `aborted`, `killed`, `cancelled` (failed);
    `checkpoint`/`preempted`/`capped`… (stopped at a checkpoint), `retry`/`requeued`… (a retry is
    pending);
  - `--completion-map status=result.state,attempt_id=run.attempt` points at other fields. With
    `attempt_id`, a record for another attempt is ignored.

  **Whose record is it?** With an `attempt_id` mapping (and `--external-attempt`), the id in the
  record decides, whatever the file times: the reliable choice when runs reuse the same path.
  Without one, nodus goes by the file's modification time:
  - a record older than the process (by more than 2 s) is an earlier run's;
  - a record that lands after the process is gone (a child still finishing, the owner's
    bookkeeping) still settles the job, for up to **10 minutes** after the end. The outcome is
    then kept (`completion.json` in the attempt), so a later run rewriting the path cannot change
    it, and the evidence says how late the record was;
  - a record written later than that is taken to be another run's, and the job stays `unknown`.

  File times come from the machine that writes the file: on NFS, keep clocks synchronized (NTP),
  or use an `attempt_id` mapping. A checkpoint stop or pending retry leaves the job `unknown`
  until a later attempt's record says otherwise.
- **Logical jobs and attempts.** Each observed PID is an attempt of a logical job. A run resumed
  under a new PID becomes the next attempt with `nodus adopt NEW_PID --job JOB`, or with the
  project's own stable `--external-id` (and `--external-attempt` for its attempt id; a duplicate is
  refused). nodus never infers a replacement from a command line.
- **Three distinct relationships.** `show` and `observations` keep them apart:
  - ancestry: the parent PID, and whether that parent is itself observed;
  - logical grouping: the job, its attempts and external ids;
  - dependencies: always none.
- **Accounting is sampled, and marked partial.** CPU and memory come from `/proc` every 2 s
  (`--sample-every DUR` changes it, from 1 s to 1 h; later attempts keep it).
  Processes shorter than that, and CPU after the last sample, are missed. When a child has its own
  observation, its CPU counts only there, never also in its parent's. A process that could not be
  sampled shows `unavailable`, not zero.
- **Progress from what it already writes**, without changing it:
  - `--progress-from tqdm`: tqdm bars in its log;
  - `--progress-regex 'epoch (?P<done>\d+)/(?P<total>\d+)'`: lines in its log;
  - `--progress-file state.json`: a JSON snapshot it rewrites;
  - `--progress-file events.jsonl`: append-only JSON events.

  With `--progress-map done=state.epoch,total=cfg.epochs,step=phase` you map its field names
  (dotted paths) to nodus' own: `progress`, `percent`, `done`, `total`, `step`, `message`,
  `steps`. The log is its stdout when that is a file, or `--log FILE`.

`--dry-run` shows what would be recorded. Registration and `unobserve` are refused in read-only
and progress-only modes.

## Recording less: `--no-log` and `--blind`

- **`--no-log`**: nodus never looks for, links or reads the process's stdout and stderr, and does
  not store their path. `--progress-from tqdm` and `--progress-regex` read the log, so they are
  refused; `--progress-file` works. The command line and directory are still recorded. (An empty
  file given with `--log` is *not* the same: the process's own stdout path is still recorded.)
- **`--blind`** (needs `-p`): also no command line, working directory or git details, and only
  numbers from the progress file (no step names or messages). Kept: the identity, times, usage,
  the names and tags you give, the paths of the files you give, and the outcome.

Both stick to the job's later attempts. A project can make either the default for every `adopt`
into it (`nodus project set PROJECT --observe blind`; see
[confidentiality.md](confidentiality.md)). Neither hides anything from your own account, which can
read `/proc` and the process's files directly: see [confidentiality.md](confidentiality.md).

## Cost

One watcher per observation samples the process tree every 2 s (`--sample-every`: slower costs
less on a run that lasts days, and misses more of short processes' CPU). It reads only the tree's own
`/proc` entries (through the kernel's `children` files) and rewrites a small `usage.json` without
flushing it to disk, so its cost does not grow with the number of processes on the machine. See
[confidentiality.md](confidentiality.md) for blinded work and `tools/bench_watchers.py` to measure
it on your server.

## The blinded view

For a blinded project, `progress-only` is not enough. `nodus blinded` (or `nodus.blinded_view()`)
is an **allowlist** instead. It shows only:

- an opaque id;
- neutral liveness: `not started`, `alive` or `not alive`;
- timestamps;
- numeric progress counters;
- resource use.

```bash
nodus blinded -p trial            # or --json
```

It never shows names, commands, arguments, environments, paths, tags, states, exit codes,
evidence, progress messages, step names, logs or outcomes. `not alive` does not say how anything
ended.

It reads only four kinds of file: `public.json`, `shim.json`, `usage.json`, and the numbers in
`progress.jsonl`. It never opens the index, job output or outcome records. It changes nothing: no
admission, no launch, no progress write, no acknowledgement, and no write of any kind.

## Notifications

Opt-in local events, with `observation.ended` kept apart from confirmed outcomes: see
[notifications.md](notifications.md).
