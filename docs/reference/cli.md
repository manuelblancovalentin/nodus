# CLI reference (nodus 0.4.0.dev0)

Generated from the code by `tools/gen_reference.py`; do not edit by hand. `man nodus` and
`nodus COMMAND --help` give the same information.

## nodus

```text
usage: nodus [-h] [--version] [--home HOME] [--read-only] [--no-logs] [--progress-only]
             COMMAND ...

Project-oriented job manager and process monitor for shared Linux servers.

positional arguments:
  COMMAND
    submit         submit a command or a flow; prints the job id
    run            submit a command and wait for it (exit code is the job's)
    ls             list jobs
    show           details, evidence and provenance of a job
    tree           dependency graph of a flow, or of the jobs connected to a job
    logs           print (or follow) a job's output
    wait           wait for jobs; exit code of the first that did not succeed
    cancel         cancel jobs or flows (whole process tree)
    slots          show or set how many jobs may run at once (store-wide or per project)
    resource       named resources jobs can need: GPUs, licences, boards, with time windows
    progress       report progress from inside a job (milestones optional)
    adopt          register an observation of a running process nodus did not start (or --scan for
                   candidates)
    observations   list observed jobs: process identity, liveness, attempts, outcome
    blinded        allowlist view for blinded projects: opaque ids, liveness, counters, usage
    notify         local notifications (opt-in): on/off, list, acknowledge
    unobserve      stop observing processes adopted with `nodus adopt` (they are not touched)
    priority       change the priority of waiting jobs (higher starts first)
    agents         set nodus up for AI coding agents: install the skills, print an AGENTS.md block
    recap          what ended since you last looked (the panel or this command), and what runs
    stores         the stores you have used, with their job and project counts (* the current)
    archive        hide finished jobs from ls and watch (records are kept)
    rerun          start a new attempt of a finished job (it waits for admission like a new job)
    resolve        record what really happened to a lost/unknown job
    project        per-project settings: how adopt observes a project by default
    stats          usage: jobs, CPU-hours and wall-hours; --hist for distributions
    paths          where this installation keeps its man page, tldr page, agent skills and store
    doctor         check this machine and report the isolation tier
    watch          live monitor panel (also: plain `nodus` in a terminal)
    tick           run one admission pass (normally automatic)
    reindex        rebuild the index from the job files

options:
  -h, --help       show this help message and exit
  --version        show program's version number and exit
  --home HOME      store directory (default: $NODUS_HOME or ~/.local/state/nodus)
  --read-only      inspect only: nothing is admitted, launched, stopped or changed
                   ($NODUS_READ_ONLY=1)
  --no-logs        never open a job's output, e.g. for blinded experiments ($NODUS_NO_LOGS=1)
  --progress-only  read-only and no logs, and progress messages hidden: bars and counts only
                   ($NODUS_PROGRESS_ONLY=1)

Run `nodus <command> -h` for details. Docs: https://github.com/manuelblancovalentin/nodus
```

Commands: [`submit`](#nodus-submit), [`run`](#nodus-run), [`ls`](#nodus-ls), [`show`](#nodus-show), [`tree`](#nodus-tree), [`logs`](#nodus-logs), [`wait`](#nodus-wait), [`cancel`](#nodus-cancel), [`slots`](#nodus-slots), [`resource`](#nodus-resource), [`progress`](#nodus-progress), [`adopt`](#nodus-adopt), [`observations`](#nodus-observations), [`blinded`](#nodus-blinded), [`notify`](#nodus-notify), [`unobserve`](#nodus-unobserve), [`priority`](#nodus-priority), [`agents`](#nodus-agents), [`recap`](#nodus-recap), [`stores`](#nodus-stores), [`archive`](#nodus-archive), [`rerun`](#nodus-rerun), [`resolve`](#nodus-resolve), [`project`](#nodus-project), [`stats`](#nodus-stats), [`paths`](#nodus-paths), [`doctor`](#nodus-doctor), [`watch`](#nodus-watch), [`tick`](#nodus-tick), [`reindex`](#nodus-reindex).

## nodus submit

```text
usage: nodus submit [-h] [-p PROJECT] [-n NAME] [-s SCOPE] [-t TAG] [--when COND] [--after JOB]
                    [--after-any JOB] [--after-fail JOB] [--shell] [--time-limit DUR]
                    [--grace DUR] [--tier {auto,systemd,detached}] [--allow-daemons] [--cwd CWD]
                    [--cpu-limit DUR] [--memory-max SIZE] [--cpus N] [--pin-cpus LIST]
                    [--stall-after DUR] [--primary NAME] [--metric-spec SPEC] [--also-log FILE]
                    [--strict] [--max-parallel MAX_PARALLEL] [-P N] [--on-end CMD] [--slots N]
                    [--needs RES[=N]] [--within-window] [--wait] [--json] [-q]
                    ...

submit a command or a flow; prints the job id

With no command, a flow (TOML or JSON) is read from stdin:  nodus submit < flow.toml

Conditions (--when) combine ok(JOB), failed(JOB), done(JOB), started(JOB), cancelled(JOB), after("HH:MM"), before(...), delay(COND, "5m"), check(JOB, "name"), state(JOB, "name"), stalled(JOB), plateau(JOB, "metric"), metric(JOB, "metric") < X, exists("/abs/path"), with &&, ||, ^ (xor), ! and parentheses. JOB is an id (12), a name (prep), scope/name, flow/task, flow/task:0 or @project/scope/name; names mean the latest such job.

positional arguments:
  command               command and arguments (use -- before it)

options:
  -h, --help            show this help message and exit
  -p, --project PROJECT
                        project (default: $NODUS_PROJECT, git repo name, or 'default')
  -n, --name NAME       job name
  -s, --scope SCOPE     namespace inside the project, e.g. sweep or sweep/lr (job is then
                        @vision/sweep/NAME); bare names in conditions look here first
  -t, --tag TAG         tag (repeatable)
  --when COND           launch condition, e.g. 'ok(12) && (failed(13) || done(14))' (repeatable:
                        ANDed)
  --after JOB           start after JOB succeeds (= ok(JOB)); JOB is an id, name, scope/name,
                        flow/task or @project/name
  --after-any JOB       start after JOB ends either way
  --after-fail JOB      start only if JOB fails
  --shell               run the command line through /bin/sh -c
  --time-limit DUR      stop the job after DUR (90s, 15m, 2h, 1d)
  --grace DUR           time between SIGTERM and SIGKILL (default 30s; 90, 2m)
  --tier {auto,systemd,detached}
                        isolation tier (default: auto)
  --allow-daemons       do not kill processes the job leaves behind
  --cwd CWD             working directory (default: current)
  --cpu-limit DUR       stop the job once its whole process tree has used DUR of CPU time (40h, 2
                        days, 90min, 1-12:00:00); ends timed_out
  --memory-max SIZE     memory limit for the whole tree (8G, 512M, 1.5T, 50%; binary units); the
                        kernel enforces it, so the job ends failed if it goes over. systemd tier
                        only
  --cpus N              at most N CPUs' worth of CPU time at any moment, for the whole tree (12,
                        0.5; up to the CPUs you may use). systemd tier only
  --pin-cpus LIST       run the job and everything it starts only on these CPUs (0-7, 0,2,4-7,
                        all)
  --stall-after DUR     show the job as stalled once it has been running DUR without a progress
                        line of any kind (nodus progress --beat, or any other report); display and
                        stalled(JOB) only, it never stops the job
  --primary NAME        what compact views show of the job's progress: progress, state, cycles, a
                        gauge or a metric
  --metric-spec SPEC    declare how to read a metric the job reports:
                        NAME:min|max[,target=X][,plateau=R/N][,smooth=W] (repeatable); the job's
                        own spec, if it sends one, wins
  --also-log FILE       another file the job writes its output to (a tool's own log; may not exist
                        yet); `nodus logs JOB --file 1` reads it. Repeatable
  --strict              refuse, rather than warn, when the program, script or --cwd does not exist
                        yet
  --max-parallel MAX_PARALLEL
                        flows: at most N tasks running at once
  -P, --priority N      admission order when slots are limited: higher first (default 0; flows:
                        every task)
  --on-end CMD          when this job ends, however it ends, run CMD (a shell command) as a job of
                        its own, once; it gets $NODUS_ENDED_JOB and takes no slot (e.g. notify-
                        send, touch a file)
  --slots N             slots this job takes from its pools while running (default 1; 0: never
                        waits for one)
  --needs RES[=N]       named resources the job needs, e.g. gpu=2 or vivado (repeatable; see
                        `nodus resource`)
  --within-window       start only if --time-limit fits before the needed resource's window closes
  --wait                wait and exit with the job's exit code
  --json                machine-readable output
  -q, --quiet
```

## nodus run

```text
usage: nodus run [-h] [-p PROJECT] [-n NAME] [-s SCOPE] [-t TAG] [--when COND] [--after JOB]
                 [--after-any JOB] [--after-fail JOB] [--shell] [--time-limit DUR] [--grace DUR]
                 [--tier {auto,systemd,detached}] [--allow-daemons] [--cwd CWD] [--cpu-limit DUR]
                 [--memory-max SIZE] [--cpus N] [--pin-cpus LIST] [--stall-after DUR]
                 [--primary NAME] [--metric-spec SPEC] [--also-log FILE] [--strict]
                 [--max-parallel MAX_PARALLEL] [-P N] [--on-end CMD] [--slots N] [--needs RES[=N]]
                 [--within-window] [--wait] [--json] [-q]
                 ...

submit a command and wait for it (exit code is the job's)

With no command, a flow (TOML or JSON) is read from stdin:  nodus submit < flow.toml

Conditions (--when) combine ok(JOB), failed(JOB), done(JOB), started(JOB), cancelled(JOB), after("HH:MM"), before(...), delay(COND, "5m"), check(JOB, "name"), state(JOB, "name"), stalled(JOB), plateau(JOB, "metric"), metric(JOB, "metric") < X, exists("/abs/path"), with &&, ||, ^ (xor), ! and parentheses. JOB is an id (12), a name (prep), scope/name, flow/task, flow/task:0 or @project/scope/name; names mean the latest such job.

positional arguments:
  command               command and arguments (use -- before it)

options:
  -h, --help            show this help message and exit
  -p, --project PROJECT
                        project (default: $NODUS_PROJECT, git repo name, or 'default')
  -n, --name NAME       job name
  -s, --scope SCOPE     namespace inside the project, e.g. sweep or sweep/lr (job is then
                        @vision/sweep/NAME); bare names in conditions look here first
  -t, --tag TAG         tag (repeatable)
  --when COND           launch condition, e.g. 'ok(12) && (failed(13) || done(14))' (repeatable:
                        ANDed)
  --after JOB           start after JOB succeeds (= ok(JOB)); JOB is an id, name, scope/name,
                        flow/task or @project/name
  --after-any JOB       start after JOB ends either way
  --after-fail JOB      start only if JOB fails
  --shell               run the command line through /bin/sh -c
  --time-limit DUR      stop the job after DUR (90s, 15m, 2h, 1d)
  --grace DUR           time between SIGTERM and SIGKILL (default 30s; 90, 2m)
  --tier {auto,systemd,detached}
                        isolation tier (default: auto)
  --allow-daemons       do not kill processes the job leaves behind
  --cwd CWD             working directory (default: current)
  --cpu-limit DUR       stop the job once its whole process tree has used DUR of CPU time (40h, 2
                        days, 90min, 1-12:00:00); ends timed_out
  --memory-max SIZE     memory limit for the whole tree (8G, 512M, 1.5T, 50%; binary units); the
                        kernel enforces it, so the job ends failed if it goes over. systemd tier
                        only
  --cpus N              at most N CPUs' worth of CPU time at any moment, for the whole tree (12,
                        0.5; up to the CPUs you may use). systemd tier only
  --pin-cpus LIST       run the job and everything it starts only on these CPUs (0-7, 0,2,4-7,
                        all)
  --stall-after DUR     show the job as stalled once it has been running DUR without a progress
                        line of any kind (nodus progress --beat, or any other report); display and
                        stalled(JOB) only, it never stops the job
  --primary NAME        what compact views show of the job's progress: progress, state, cycles, a
                        gauge or a metric
  --metric-spec SPEC    declare how to read a metric the job reports:
                        NAME:min|max[,target=X][,plateau=R/N][,smooth=W] (repeatable); the job's
                        own spec, if it sends one, wins
  --also-log FILE       another file the job writes its output to (a tool's own log; may not exist
                        yet); `nodus logs JOB --file 1` reads it. Repeatable
  --strict              refuse, rather than warn, when the program, script or --cwd does not exist
                        yet
  --max-parallel MAX_PARALLEL
                        flows: at most N tasks running at once
  -P, --priority N      admission order when slots are limited: higher first (default 0; flows:
                        every task)
  --on-end CMD          when this job ends, however it ends, run CMD (a shell command) as a job of
                        its own, once; it gets $NODUS_ENDED_JOB and takes no slot (e.g. notify-
                        send, touch a file)
  --slots N             slots this job takes from its pools while running (default 1; 0: never
                        waits for one)
  --needs RES[=N]       named resources the job needs, e.g. gpu=2 or vivado (repeatable; see
                        `nodus resource`)
  --within-window       start only if --time-limit fits before the needed resource's window closes
  --wait                wait and exit with the job's exit code
  --json                machine-readable output
  -q, --quiet
```

## nodus ls

```text
usage: nodus ls [-h] [-p PROJECT] [-s STATE] [-t TAG] [--scope SCOPE] [-a] [--archived] [-n LIMIT]
                [--json]

options:
  -h, --help            show this help message and exit
  -p, --project PROJECT
  -s, --state STATE     comma-separated states, or 'active'
  -t, --tag TAG
  --scope SCOPE         only this scope and the scopes inside it
  -a, --all             include tasks of flows
  --archived            include archived jobs
  -n, --limit LIMIT
  --json
```

## nodus show

```text
usage: nodus show [-h] [--json] [-p PROJECT] [-s SCOPE] JOB

positional arguments:
  JOB                   id, name, scope/name, flow/task, @project/name

options:
  -h, --help            show this help message and exit
  --json
  -p, --project PROJECT
                        look names up in this project (default: $NODUS_PROJECT, git repo name, or
                        'default')
  -s, --scope SCOPE     ... and in this scope, then the scopes around it
```

## nodus tree

```text
usage: nodus tree [-h] [--no-conditions] [-p PROJECT] [-s SCOPE] JOB

positional arguments:
  JOB                   id, name, scope/name, flow/task, @project/name

options:
  -h, --help            show this help message and exit
  --no-conditions       do not print multi-dependency conditions
  -p, --project PROJECT
                        look names up in this project (default: $NODUS_PROJECT, git repo name, or
                        'default')
  -s, --scope SCOPE     ... and in this scope, then the scopes around it
```

## nodus logs

```text
usage: nodus logs [-h] [-f] [-n N] [--attempt ATTEMPT] [--file N] [--all] [-q] [-p PROJECT]
                  [-s SCOPE]
                  JOB

positional arguments:
  JOB                   id, name, scope/name, flow/task, @project/name

options:
  -h, --help            show this help message and exit
  -f, --follow
  -n, --lines N         only the last N lines
  --attempt ATTEMPT
  --file N              another log of the job (submit --also-log): its number, name or path
  --all                 the output, then each other log, with a header for each
  -q, --quiet           don't mention the job's other logs
  -p, --project PROJECT
                        look names up in this project (default: $NODUS_PROJECT, git repo name, or
                        'default')
  -s, --scope SCOPE     ... and in this scope, then the scopes around it
```

## nodus wait

```text
usage: nodus wait [-h] [--timeout DUR] [--json] [-q] [--tree] [--any] [-p PROJECT] [-s SCOPE]
                  JOB [JOB ...]

positional arguments:
  JOB

options:
  -h, --help            show this help message and exit
  --timeout DUR         give up after DUR (90, 90s, 15m, 2h; a bare number is seconds)
  --json
  -q, --quiet
  --tree                also wait for every job whose condition names these jobs, transitively
                        (the whole chain started from them)
  --any                 return as soon as one of them ends (its exit code)
  -p, --project PROJECT
                        look names up in this project (default: $NODUS_PROJECT, git repo name, or
                        'default')
  -s, --scope SCOPE     ... and in this scope, then the scopes around it
```

## nodus cancel

```text
usage: nodus cancel [-h] [--dependents] [-p PROJECT] [-s SCOPE] JOB [JOB ...]

positional arguments:
  JOB

options:
  -h, --help            show this help message and exit
  --dependents          also cancel every job not yet started whose condition names these jobs
                        (transitively)
  -p, --project PROJECT
                        look names up in this project (default: $NODUS_PROJECT, git repo name, or
                        'default')
  -s, --scope SCOPE     ... and in this scope, then the scopes around it
```

## nodus slots

```text
usage: nodus slots [-h] [-p PROJECT] [--json] [limit]

Show slot pools, or set a limit: `nodus slots 14` (store-wide), `nodus slots 4 -p vision` (one
project), `nodus slots off [-p P]` (remove). Each running job takes its --slots (default 1) from
every pool that applies to it. Limits only gate admission: running jobs are never stopped.

positional arguments:
  limit                 new limit (a number, or 'off')

options:
  -h, --help            show this help message and exit
  -p, --project PROJECT
                        the project's pool instead of the store-wide one
  --json
```

## nodus resource

```text
usage: nodus resource [-h] [--json] ACTION ...

List resources, or define them. A job asks with --needs NAME[=N]; it starts only when every
resource it needs has room and an open window. Resources belong to your store: their counts cover
your own jobs only, not other users' on the same machine.

positional arguments:
  ACTION
    ls        list resources (default)
    add       define a resource, or update one
    window    replace a resource's time windows
    rm        remove a resource definition

options:
  -h, --help  show this help message and exit
  --json
```

## nodus progress

```text
usage: nodus progress [-h] [-s STEP] [-m MESSAGE] [--steps NAME [NAME ...]] [--parallel]
                      [--check NAME] [--result RESULT] [--state NAME] [--cycle [N]]
                      [--gauge NAME=VALUE] [--metric NAME=VALUE] [--metric-spec SPEC] [--beat]
                      [--primary NAME] [--job JOB]
                      [value]

Examples, from a job's script: nodus progress 0.42 | nodus progress 3/10 | nodus progress --steps
prep train eval | nodus progress 5/20 --step train -m 'epoch 5' | nodus progress --check case1
--result pass. Same as appending to $NODUS_PROGRESS, e.g. echo 'train 5/20' >> "$NODUS_PROGRESS".

positional arguments:
  value                 a fraction (0.42), a percentage (42%) or counts (3/10)

options:
  -h, --help            show this help message and exit
  -s, --step STEP       the milestone this is about; moving to another closes the current one
  -m, --message MESSAGE
                        a short note shown with the progress
  --steps NAME [NAME ...]
                        declare the milestones up front, in order
  --parallel            the job's steps run side by side: reporting one does not close the others
                        (also detected when a step comes back after another reported)
  --check NAME          record a named check (with --result), e.g. a test case
  --result RESULT       the check's result: pass, fail, skip, or your own word
  --state NAME          the job's current state (idle, fetching, ...): it may change back and
                        repeat; nodus shows the time spent in it
  --cycle [N]           one more cycle done, or with N the absolute count (loops without an end)
  --gauge NAME=VALUE    a level that goes up and down, e.g. queue=42 (repeatable)
  --metric NAME=VALUE   a named number over time, e.g. loss=0.231 (repeatable): nodus keeps the
                        last and best values, the trend and a short history
  --metric-spec SPEC    how to read a metric: NAME:min|max[,target=X][,plateau=R/N][,smooth=W],
                        e.g. 'loss:min,target=0.05,plateau=0.1%/20' (plateau: improved by less
                        than R over N points)
  --beat                say the job is alive (any other report counts too); see submit --stall-
                        after
  --primary NAME        what compact views show: progress, state, cycles, a gauge's or a metric's
                        name
  --job JOB             report for this job instead of the one we are running in
```

## nodus adopt

```text
usage: nodus adopt [-h] [--scan [REGEX]] [--all] [--job JOB] [--external-id ID]
                   [--external-attempt ID] [-p PROJECT] [-n NAME] [-s SCOPE] [-t TAG]
                   [--completion-file FILE] [--completion-map FIELD=PATH,...] [--log FILE]
                   [--sample-every DUR] [--blind] [--no-log] [--progress-from {tqdm}]
                   [--progress-regex RE] [--progress-file FILE] [--progress-format {json,jsonl}]
                   [--progress-map FIELD=PATH,...] [--tier {auto,systemd,detached}] [--dry-run]
                   [--json]
                   [pid]

Observe a running process as a job: it shows in ls/show/the panel with its progress. Observation is kept apart from execution: nodus never signals, cancels, restarts, retries, schedules or changes it, it claims no slots or resources, other jobs cannot depend on it, and registering starts nothing (no admission). `unobserve` only stops watching. nodus cannot see the exit code of a process it did not start: a process that vanishes only ends the observation (unknown). Completion, failure, a checkpoint stop or a pending retry come from the owning system's completion record (--completion-file). A resumed run under a new PID is the next attempt of the same job: nodus adopt NEW_PID --job JOB, or the project's stable --external-id.

  nodus adopt --scan                       # your background processes nodus does not know
  nodus adopt 4242 -n train -p vision --completion-file runs/a/done.json --progress-from tqdm
  nodus adopt 4242 -p vision --external-id run-17 --external-attempt 1 \
        --progress-file run/state.json --progress-map done=epoch,total=epochs
  nodus adopt 5151 -p vision --external-id run-17 --external-attempt 2   # the resumed run

positional arguments:
  pid                   process to observe (one of yours)

options:
  -h, --help            show this help message and exit
  --scan [REGEX]        list your processes nodus does not know (optionally only commands matching
                        REGEX)
  --all                 --scan: every process, not just likely background work
  --job JOB             register the PID as the next attempt of this observed job
  --external-id ID      the project's own stable id for this logical job; a later PID with the
                        same id (in the same project) becomes its next attempt
  --external-attempt ID
                        the project's own id for this attempt (recorded; a duplicate is refused)
  -p, --project PROJECT
                        project (default: from the process's directory)
  -n, --name NAME       job name
  -s, --scope SCOPE     namespace inside the project
  -t, --tag TAG         tag (repeatable)
  --completion-file FILE
                        JSON record its owner writes: exit_code/returncode, or status
                        (completed/ok..., failed/error..., checkpoint/preempted/capped...,
                        retry/requeued...); must be newer than the process
  --completion-map FIELD=PATH,...
                        where exit_code, status and attempt_id are in that record, e.g.
                        status=result.state,attempt_id=run.attempt (with attempt_id, a record for
                        another attempt is ignored)
  --log FILE            the file it writes its output to (default: its stdout, if a file)
  --sample-every DUR    time between samples of the process tree's CPU and memory (default 2s; 1s
                        to 1h). Slower costs less on a run that lasts days, but CPU a process uses
                        after its last sample is missed (short-lived children most). Kept for the
                        job's later attempts
  --blind               record as little as possible: no command, directory, git details or log,
                        and only numbers from a progress source (implies --no-log; needs -p). Not
                        protection from your own account: see docs/confidentiality.md
  --no-log              never look for, record, link or read its output (stdout/stderr); also for
                        its later attempts. Command, directory, progress and usage are still
                        recorded
  --progress-from {tqdm}
                        read progress bars printed by tqdm in its log
  --progress-regex RE   read progress from its log: groups (?P<done>)/(?P<total>), (?P<pct>) or
                        (?P<frac>); optional (?P<step>) and (?P<message>)
  --progress-file FILE  a progress file it already writes: a JSON snapshot it rewrites, or JSONL
                        events
  --progress-format {json,jsonl}
                        default: from the extension (.jsonl: events)
  --progress-map FIELD=PATH,...
                        nodus field = dotted path in its records; fields: progress (0..1),
                        percent, done, total, step, message, steps. E.g.
                        done=state.epoch,total=config.epochs,step=phase
  --tier {auto,systemd,detached}
                        where the watcher runs (default: auto)
  --dry-run             show what would be recorded, observe nothing
  --json
```

## nodus observations

```text
usage: nodus observations [-h] [-p PROJECT] [--active] [--json]

options:
  -h, --help            show this help message and exit
  -p, --project PROJECT
  --active              only those still being watched
  --json
```

## nodus blinded

```text
usage: nodus blinded [-h] [-p PROJECT] [--json]

Shows only opaque ids, neutral liveness (not started / alive / not alive), timestamps, numeric
progress and resource use. Never names, commands, paths, environments, states, outcomes, evidence,
messages or logs. Reads only an allowlist of files, never the index or job output, and changes
nothing (no refresh, no admission, no writes).

options:
  -h, --help            show this help message and exit
  -p, --project PROJECT
  --json
```

## nodus notify

```text
usage: nodus notify [-h] [--all] [--blinded PROJECT] [--unblind PROJECT] [--json]
                    [{ls,on,off,status,ack}] [ids ...]

Local only: events are recorded in the store, nothing is sent anywhere. `observation.ended` means
an observed process is gone, not that its work completed;
`job.completed`/`job.failed`/`job.checkpoint`/`job.retry` come from its owner's record.

positional arguments:
  {ls,on,off,status,ack}
  ids                   ack: event ids or unique prefixes

options:
  -h, --help            show this help message and exit
  --all                 ls: include acknowledged
  --blinded PROJECT     on: this project's events carry only an opaque id and `activity.ended`
  --unblind PROJECT
  --json
```

## nodus unobserve

```text
usage: nodus unobserve [-h] [-p PROJECT] [-s SCOPE] JOB [JOB ...]

positional arguments:
  JOB

options:
  -h, --help            show this help message and exit
  -p, --project PROJECT
                        look names up in this project (default: $NODUS_PROJECT, git repo name, or
                        'default')
  -s, --scope SCOPE     ... and in this scope, then the scopes around it
```

## nodus priority

```text
usage: nodus priority [-h] [-p PROJECT] [-s SCOPE] N JOB [JOB ...]

positional arguments:
  N
  JOB

options:
  -h, --help            show this help message and exit
  -p, --project PROJECT
                        look names up in this project (default: $NODUS_PROJECT, git repo name, or
                        'default')
  -s, --scope SCOPE     ... and in this scope, then the scopes around it
```

## nodus agents

```text
usage: nodus agents [-h] [--project-dir DIR] [--dir PATH] [--dry-run] [-q]
                    {install,snippet,path} [{claude}]

install: copy nodus' agent skills where an agent finds them (Claude Code: ~/.claude/skills, or
PROJECT/.claude/skills with --project-dir; any folder with --dir). Only nodus-* skills are
replaced. snippet: print a block for a project's AGENTS.md or CLAUDE.md, which other agents read.
path: where this installation keeps the skills. See docs/agents.md.

positional arguments:
  {install,snippet,path}
  {claude}              which agent's skills folder (default claude)

options:
  -h, --help            show this help message and exit
  --project-dir DIR     install into this project instead of for your user
  --dir PATH            install into this folder
  --dry-run             say what would change; change nothing
  -q, --quiet
```

## nodus recap

```text
usage: nodus recap [-h] [--since WHEN] [-p PROJECT] [--limit N] [--keep] [--mark] [--json]

options:
  -h, --help            show this help message and exit
  --since WHEN          a duration back (8h, 2d) or a time ("09:00"); default: when you last
                        looked, or a day
  -p, --project PROJECT
                        only this project
  --limit N             jobs listed per group (default 10)
  --keep                don't count this as looking (the default with --json or when not printing
                        to a terminal)
  --mark                count this as looking even with --json or into a pipe
  --json
```

## nodus stores

```text
usage: nodus stores [-h] [--projects] [--forget PATH] [--json]

options:
  -h, --help     show this help message and exit
  --projects     list each store's projects with job counts
  --forget PATH  drop a store from the list (its files are untouched)
  --json
```

## nodus archive

```text
usage: nodus archive [-h] [--undo] [--auto [POLICY]] [--now] [--pack] [--unpack]
                     [--pack-after DUR] [--json] [-p PROJECT] [-s SCOPE]
                     [JOB ...]

Archive jobs by hand, or set when finished jobs are archived automatically: nodus archive --auto
succeeded=3d,failed=2w (default: succeeded, cancelled and skipped after 3 days, failed after 14),
--auto off, or --auto with no value to show the policy.

positional arguments:
  JOB

options:
  -h, --help            show this help message and exit
  --undo                unarchive
  --auto [POLICY]       show or set automatic archiving for this store (KIND=DURATION,... |
                        default | off)
  --now                 with --auto: apply the policy now
  --pack                keep archived jobs' records in one zip and their logs gzipped (every
                        archived job when none is named); everything reads them as before
  --unpack              restore packed jobs' files exactly
  --pack-after DUR      pack archived jobs automatically this long after archiving (30d), or off
                        (the default)
  --json
  -p, --project PROJECT
                        look names up in this project (default: $NODUS_PROJECT, git repo name, or
                        'default')
  -s, --scope SCOPE     ... and in this scope, then the scopes around it
```

## nodus rerun

```text
usage: nodus rerun [-h] [--ignore-condition] [--wait] [-p PROJECT] [-s SCOPE] JOB

Request a new attempt. It goes through admission like a new job (slots, flow max_parallel,
resources, priority, its condition) and runs with your current environment (the original one is
not kept; differences are recorded, see `nodus show`). Refused for unknown jobs (resolve them
first) and when the job's condition can no longer be met.

positional arguments:
  JOB                   id, name, scope/name, flow/task, @project/name

options:
  -h, --help            show this help message and exit
  --ignore-condition    run it even though its condition can no longer be met (recorded)
  --wait
  -p, --project PROJECT
                        look names up in this project (default: $NODUS_PROJECT, git repo name, or
                        'default')
  -s, --scope SCOPE     ... and in this scope, then the scopes around it
```

## nodus resolve

```text
usage: nodus resolve [-h] --as {failed,succeeded} [--note NOTE] [-p PROJECT] [-s SCOPE] JOB

positional arguments:
  JOB                   id, name, scope/name, flow/task, @project/name

options:
  -h, --help            show this help message and exit
  --as {failed,succeeded}
  --note NOTE
  -p, --project PROJECT
                        look names up in this project (default: $NODUS_PROJECT, git repo name, or
                        'default')
  -s, --scope SCOPE     ... and in this scope, then the scopes around it
```

## nodus project

```text
usage: nodus project [-h] [--observe {normal,no-log,blind}] [--note NOTE] [--json]
                     [{ls,show,set}] [PROJECT]

  nodus project ls
  nodus project show trial
  nodus project set trial --observe blind     # adopt -p trial acts as --blind

The setting is a floor: adopt is at least that strict, never less. Weakening it is a change of the setting, kept in its history, that affects only later adoptions. Adopting without -p into a project set to blind or no-log is refused.

positional arguments:
  {ls,show,set}
  PROJECT

options:
  -h, --help            show this help message and exit
  --observe {normal,no-log,blind}
                        how adopt observes this project's processes at least
  --note NOTE           why (kept in the setting's history)
  --json
```

## nodus stats

```text
usage: nodus stats [-h] [--by {project,flow,tag,day,state,name,all}]
                   [--hist {wall,cpu,mem,eff,wait,outcome}] [--bins N] [-p PROJECT] [--since DUR]
                   [--json]

options:
  -h, --help            show this help message and exit
  --by {project,flow,tag,day,state,name,all}
                        group by (--hist: not flow; 'all' for one group)
  --hist {wall,cpu,mem,eff,wait,outcome}
                        histograms of finished jobs per group: run time, CPU time, peak memory,
                        CPU efficiency (cores busy), queue wait, or how they ended (success rate)
  --bins N              bins per histogram (default 8)
  -p, --project PROJECT
  --since DUR           only jobs submitted in the last DUR (e.g. 7d)
  --json
```

## nodus paths

```text
usage: nodus paths [-h] [--json] [{python,package,man,tldr,skills,store}]

Print where this installation's files are: the interpreter, the package, the man page, the tldr page, the agent skills, and the store. Changes nothing.

positional arguments:
  {python,package,man,tldr,skills,store}
                        print only this path (for scripts)

options:
  -h, --help            show this help message and exit
  --json

Examples:
  man -l "$(nodus paths man)"
  cp -r "$(nodus paths skills)"/nodus-jobs ~/.claude/skills/
```

## nodus doctor

```text
usage: nodus doctor [-h] [--json]

options:
  -h, --help  show this help message and exit
  --json
```

## nodus watch

```text
usage: nodus watch [-h] [-p PROJECT] [-n SEC] [-a] [--bell]

options:
  -h, --help            show this help message and exit
  -p, --project PROJECT
                        only this project
  -n, --interval SEC    refresh period (default 1)
  -a, --active          start showing active jobs only
  --bell                ring the terminal bell when a job ends (toggle with b)
```

## nodus tick

```text
usage: nodus tick [-h] [-q]

options:
  -h, --help   show this help message and exit
  -q, --quiet
```

## nodus reindex

```text
usage: nodus reindex [-h]

options:
  -h, --help  show this help message and exit
```
