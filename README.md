<p align="center">
  <img src="https://raw.githubusercontent.com/manuelblancovalentin/nodus/main/docs/imgs/logo.png" alt="nodus" width="140"/>
</p>

<h1 align="center">nodus</h1>

<p align="center">
  <b>A job manager and live process monitor for shared Linux servers.</b><br/>
  No root. No daemon. Every job supervised, accounted for and remembered.<br/>
  <a href="https://www.blancovalentin.me/nodus/">www.blancovalentin.me/nodus</a>
</p>

<p align="center">
  <a href="https://pypi.org/project/nodus/"><img src="https://img.shields.io/pypi/v/nodus" alt="PyPI"/></a>
  <a href="https://github.com/manuelblancovalentin/nodus/actions/workflows/ci.yml"><img src="https://github.com/manuelblancovalentin/nodus/actions/workflows/ci.yml/badge.svg" alt="CI"/></a>
  <img src="https://img.shields.io/badge/python-3.10%2B-blue" alt="Python 3.10+"/>
  <img src="https://img.shields.io/badge/license-MIT-green" alt="MIT"/>
  <a href="https://doi.org/10.5281/zenodo.25075852"><img src="https://zenodo.org/badge/DOI/10.5281/zenodo.25075852.svg" alt="DOI"/></a>
</p>

<p align="center">
  <img src="https://raw.githubusercontent.com/manuelblancovalentin/nodus/main/docs/imgs/demo-watch.gif" alt="The nodus monitor panel: a summary of what ended while you were away, a live tree of projects, flows and jobs with CPU and memory, a job waiting on a delay, streaming logs, process trees, dependency graphs, and the stats and stores views" width="100%"/>
</p>

You run many long jobs on a machine you share and don't administer: parameter sweeps, training runs,
simulations, EDA tool flows. nodus runs them, keeps them alive after you log out, shows them live,
and keeps a durable record you can query at any later moment:

- **What exactly ran:** command, working directory, interpreter, git commit and dirty state, captured
  automatically.
- **What it cost:** CPU time **including every subprocess and daemonized child**, kept separate from
  wall time.
- **What happened:** an evidence-based state per attempt. After a crash or a reboot nodus says `lost`
  or `running_unsupervised`. It never guesses `failed` or `succeeded`.
- **What runs next:** jobs start when a **condition** over other jobs (and time) becomes true, in
  **priority** order, within the **slots** you allow. Whole graphs of jobs can be piped in as one
  *flow*.

> **Status: stable (0.3.0), a complete rewrite.** It is incompatible with nodus 0.1.x, whose code
> remains in the history under the tag `legacy-0.1.1`. Linux only.

**Contents:** [Install](#install) · [Use it with your AI agent](#use-it-with-your-ai-agent) · [Quick start](#quick-start) · [What it does](#what-it-does) · [The guide](https://github.com/manuelblancovalentin/nodus/blob/main/docs/guide.md) · [More documentation](#more-documentation)

## Install

Linux, Python >= 3.10. One install gives the CLI, the Python API and the monitor panel.

```bash
pipx install "nodus==0.3.0"      # the nodus command, in its own environment (recommended)
uv tool install "nodus==0.3.0"   # the same, with uv
pip install "nodus==0.3.0"       # to `import nodus` from a project's virtual environment
nodus --version                    # nodus 0.3.0
nodus doctor                       # isolation tier, linger, store
```

> **Since 0.2.0, nodus replaces the unrelated legacy 0.1.x** that `pip install nodus` used to give. A plain
> `pip install nodus` (or `pipx`/`uv tool install nodus`) now installs this version too; naming it,
> as above, keeps an install reproducible. An environment whose scripts still use the legacy
> 0.1.x must pin `nodus==0.1.1` (see
> [legacy 0.1.x](https://github.com/manuelblancovalentin/nodus/blob/main/docs/install.md#legacy-nodus-01x)).

To try unreleased work instead, install a commit from `main` by its full hash:
`pipx install "git+https://github.com/manuelblancovalentin/nodus@<COMMIT>"`.

**For every user of a machine:** `sudo pipx install --global "nodus==0.3.0"` (pipx 1.5 or
newer). Users share the read-only install, and each keeps a private store. Managed servers can
install versions side by side, with every dependency locked by hash, and switch the default
deliberately ([docs/deploy.md](https://github.com/manuelblancovalentin/nodus/blob/main/docs/deploy.md)).
See [docs/install.md](https://github.com/manuelblancovalentin/nodus/blob/main/docs/install.md#three-installation-profiles)
for the three profiles.

Jobs run with the environment and the `python` of the shell that submits them, not with nodus'
own interpreter, so a pipx install works with any conda env or venv.

**Before upgrading,** let running and waiting jobs finish, back up the store, and install the new
version next to the old one. [docs/install.md](https://github.com/manuelblancovalentin/nodus/blob/main/docs/install.md) covers:
- durable install locations;
- upgrading and rolling back with a store backup;
- compatibility checks;
- telling this nodus from legacy 0.1.x.

## Use it with your AI agent

nodus is built to be driven by coding agents (Claude Code, Codex, Cursor...) as well as by people:
agents submit work that outlives their session, chain it with conditions, and are woken when it
ends instead of polling.

```bash
nodus agents install                 # Claude Code: nodus' skills into ~/.claude/skills
nodus agents snippet >> AGENTS.md    # the rules, for agents that read AGENTS.md or CLAUDE.md
```

Then ask your agent to "run the sweep with nodus and tell me when it's done". It submits named
jobs, runs `nodus wait --tree` in the background, and reads results as JSON. What agents should and
should not do, and how they can ask for features: [docs/agents.md](https://github.com/manuelblancovalentin/nodus/blob/main/docs/agents.md).

## Quick start

<p align="center">
  <img src="https://raw.githubusercontent.com/manuelblancovalentin/nodus/main/docs/imgs/demo-cli.gif" alt="Submitting named jobs with dependencies and conditions, piping in a sweep, listing, drawing the tree, waiting for the first job to end, reading logs, a delayed job with an on-end command, run-time histograms and a recap" width="85%"/>
</p>

```bash
nodus doctor                                            # your isolation tier; do jobs survive logout?
loginctl enable-linger                                  # if doctor says linger is off (on a server)
nodus submit -n prep -- python prep.py                  # name your jobs...
nodus submit -n train --after prep -- python train.py   # ...and refer to them by name
nodus submit --when 'ok(train) || failed(prep)' -- python report.py
nodus submit < sweep.toml                               # a whole graph, piped in
nodus run -- python quick_check.py      # submit and wait; exits with the job's exit code
nodus ls                                # jobs, states, elapsed and CPU time
nodus tree sweep                        # the dependency graph
nodus show train                        # details, evidence, provenance
nodus logs -f train                     # follow output
nodus submit -n build --also-log out/vivado.log -- vivado -mode batch -source run.tcl
nodus logs build --file 1               # the tool's own log
nodus cancel train                      # stops the whole process tree, daemons included
nodus slots 8                           # at most 8 jobs at once; the rest queue by priority
nodus submit --needs gpu=2 -- python train.py   # gets 2 free GPUs in CUDA_VISIBLE_DEVICES
nodus stats --by project                # jobs, attempts, CPU-hours and wall-hours (all attempts and latest)
nodus recap                             # what ended since you last looked
nodus                                   # the live monitor panel (same as `nodus watch`)
```

## What it does

- **The monitor panel** (`nodus`): a live tree of projects, flows and jobs with CPU, memory,
  progress and ETAs, logs, process trees and dependency graphs; stats and stores views; a summary
  of what ended while you were away. [More](https://github.com/manuelblancovalentin/nodus/blob/main/docs/guide.md#the-monitor-panel)
- **Names and conditions:** refer to jobs by name; start them on `ok(a) && !failed(b)`, times,
  `delay(..., "5m")`, a job's named check or a marker file. [More](https://github.com/manuelblancovalentin/nodus/blob/main/docs/guide.md#conditions-jobs-that-start-on-logic)
- **Flows:** a whole graph of jobs, piped in as TOML or JSON, with matrix sweeps. [More](https://github.com/manuelblancovalentin/nodus/blob/main/docs/guide.md#flows-a-whole-graph-as-one-job)
- **Slots, priorities and resources:** at most N jobs at once; GPUs, licences and boards with
  device allocation and time windows. [More](https://github.com/manuelblancovalentin/nodus/blob/main/docs/guide.md#slots-and-priorities)
- **Progress and milestones** reported by jobs, with bars and ETAs; states, cycle counts and
  gauges for loops and services, which show as stalled when they go silent; metrics with their
  best value, trend and plateau. [More](https://github.com/manuelblancovalentin/nodus/blob/main/docs/guide.md#progress-and-milestones)
- **Limits** on CPU time, memory and CPUs for a job's whole process tree. [More](https://github.com/manuelblancovalentin/nodus/blob/main/docs/guide.md#limits-cpu-time-memory-and-cpus)
- **Reruns, accounting and stats:** every attempt kept; CPU and wall hours per project;
  histograms of run time, CPU, memory and success rate; automatic archiving. [More](https://github.com/manuelblancovalentin/nodus/blob/main/docs/guide.md#reruns-and-accounting)
- **Observing processes nodus did not start,** strictly read-only, and **blinded monitoring** for
  confidential work. [More](https://github.com/manuelblancovalentin/nodus/blob/main/docs/guide.md#read-only-and-blinded-monitoring)
- **Being told when work ends:** `nodus wait --tree`, `submit --on-end CMD`, the panel's bell.
  [More](https://github.com/manuelblancovalentin/nodus/blob/main/docs/notifications.md)
- **A Python API** with the same model: `with nodus.JobManager(): ...`, `a & ~b` conditions. [More](https://github.com/manuelblancovalentin/nodus/blob/main/docs/guide.md#python-api)

How it works, in short: each job gets a small supervisor (a systemd user unit when available, a
detached process otherwise) that records its exit, CPU time and every descendant process. Files
are the truth; an SQLite index makes queries fast and can be rebuilt. There is no daemon: whoever
runs nodus next does the admission work. [More](https://github.com/manuelblancovalentin/nodus/blob/main/docs/guide.md#how-it-works-short-version)

## Roadmap

1. **Now:**
   - supervisor, ledger, evidence-based states, conditions, flows, names and scopes;
   - slot pools and priorities;
   - named resources (GPUs, licences, boards) with device allocation and time windows;
   - progress and milestones reported by jobs, with bars and ETAs; states, cycles, gauges and
     stall detection for jobs without an end; metrics with plateaus and targets (`state()`,
     `stalled()`, `plateau()`, `metric()` conditions);
   - CPU-time, memory and CPU limits for a job's whole process tree;
   - observing processes started outside nodus (`adopt`), strictly passive and kept apart from
     execution, with per-project blind or no-log defaults;
   - an allowlist view for blinded projects (`blinded`);
   - local notifications, opt-in, recorded in the store only (`notify`);
   - delays and evidence in conditions (`delay`, `check`, `exists`), `wait --tree`, `--on-end`;
   - stats histograms, automatic archiving, a recap of what ended while you were away;
   - CLI: `submit`, `run`, `ls`, `show`, `tree`, `logs`, `wait`, `cancel`, `rerun`, `archive`,
     `slots`, `priority`, `resource`, `progress`, `resolve`, `stats`, `doctor`, `adopt`,
     `observations`, `unobserve`, `blinded`, `notify`, `project`, `recap`, `stores`, `agents`;
   - the live monitor panel (`nodus watch`).
2. **Next:**
   - shared resources across users (a cooperative calendar and lease files);
   - budgets;
   - delivering notifications beyond the store, and triggers that submit jobs on events (designed,
     not implemented).
3. **Then:**
   - Slurm and SSH backends.

## More documentation

- [the guide](https://github.com/manuelblancovalentin/nodus/blob/main/docs/guide.md): every feature, one topic per section;
- [using nodus with AI agents](https://github.com/manuelblancovalentin/nodus/blob/main/docs/agents.md);
- the website, [www.blancovalentin.me/nodus](https://www.blancovalentin.me/nodus/), with the
  documentation of each release;
- [installing, upgrading and rolling back](https://github.com/manuelblancovalentin/nodus/blob/main/docs/install.md), [deploying on a managed multi-user server](https://github.com/manuelblancovalentin/nodus/blob/main/docs/deploy.md), and a [quick start](https://github.com/manuelblancovalentin/nodus/blob/main/docs/quickstart.md);
- [states, failures, recovery and reruns](https://github.com/manuelblancovalentin/nodus/blob/main/docs/states.md), [observation](https://github.com/manuelblancovalentin/nodus/blob/main/docs/observation.md), [notifications](https://github.com/manuelblancovalentin/nodus/blob/main/docs/notifications.md) and [troubleshooting](https://github.com/manuelblancovalentin/nodus/blob/main/docs/troubleshooting.md);
- the [CLI](https://github.com/manuelblancovalentin/nodus/blob/main/docs/reference/cli.md) and [Python API](https://github.com/manuelblancovalentin/nodus/blob/main/docs/reference/python.md) references, generated from the code;
- [how nodus compares](https://github.com/manuelblancovalentin/nodus/blob/main/docs/comparison.md) and [versions and compatibility](https://github.com/manuelblancovalentin/nodus/blob/main/docs/compatibility.md);
- `man nodus` (installed with the package, or `man -l man/nodus.1` from a checkout);
- a [tldr page](https://github.com/manuelblancovalentin/nodus/blob/main/docs/tldr/nodus.md);
- [agent skills](https://github.com/manuelblancovalentin/nodus/blob/main/skills/README.md) that teach coding agents to run, chain and debug nodus jobs;
- [design notes](https://github.com/manuelblancovalentin/nodus/blob/main/docs/design.md);
- the demos above are recorded with [docs/demo/record.py](https://github.com/manuelblancovalentin/nodus/blob/main/docs/demo/record.py) (real shell, real
  panel), so they can be regenerated after UI changes.

## Community

- Questions and ideas: [Discussions](https://github.com/manuelblancovalentin/nodus/discussions).
- Bugs and requests: [issues](https://github.com/manuelblancovalentin/nodus/issues).
- Contributing: [CONTRIBUTING.md](https://github.com/manuelblancovalentin/nodus/blob/main/CONTRIBUTING.md) and the [Code of Conduct](https://github.com/manuelblancovalentin/nodus/blob/main/CODE_OF_CONDUCT.md).
- Security reports: [SECURITY.md](https://github.com/manuelblancovalentin/nodus/blob/main/SECURITY.md).
- Citing nodus: [CITATION.cff](https://github.com/manuelblancovalentin/nodus/blob/main/CITATION.cff), or the
  Zenodo DOI [10.5281/zenodo.25075852](https://doi.org/10.5281/zenodo.25075852) (all versions; 0.3.0 is
  [10.5281/zenodo.25413134](https://doi.org/10.5281/zenodo.25413134)).

## License

MIT © Manuel Blanco Valentin
