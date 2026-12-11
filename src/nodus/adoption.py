"""Observing processes nodus did not start (``nodus adopt``): register, list, inspect, forget.

Observation is kept apart from execution. An observed process stays its owner's: nodus records
it as a job and runs a *watcher* beside it (the shim in watch mode), which only reads /proc and
files. Nothing in nodus signals, cancels, restarts, retries, renices, reparents or limits it or its
descendants, and observing never starts other work:
- registering writes only to the observer's own store and runs no admission tick, and neither does
  the watcher when the process ends;
- ``cancel``, ``rerun`` and ``priority`` refuse observed jobs, for every caller;
- observed jobs claim no slots or resources and cannot be dependencies of other jobs;
- ``unobserve`` (forget) only stops the watcher.

* **Identity:** host, boot id, PID and start time, owned by this user; a pidfd where supported.
* **Logical job and attempts:** each observed PID is an attempt of a job. A resumed run under a
  new PID is added explicitly, with ``job=`` or the project's stable ``external_id`` (never
  inferred from the command line), and may carry the project's own ``external_attempt`` id.
* **Outcome:** only the owning system's completion record establishes completion, failure, a
  checkpoint stop or a pending retry. A vanished process only ends the observation (unknown).
* **Accounting:** sampled from /proc and marked partial; subtrees watched by other observations
  are excluded, so a parent and a child observed separately are not counted twice.
* **Progress** comes from what the process already produces: its log (tqdm, a regex), a JSON
  snapshot file or a JSONL events file, with fields mapped to nodus' own.
* **Logs:** by default its stdout/stderr file, if it writes to one, becomes the job's log. With
  ``no_log`` (``adopt --no-log``) nodus never looks for, records, links or reads them: no path is
  stored and ``nodus logs`` shows only a notice. It stays that way for the job's later attempts.
  This suppresses logs only: the command line, working directory, names, tags, timings, usage,
  progress and the completion record's outcome are still recorded and shown.
* **Blind observation** (``blind``, ``adopt --blind``) also minimizes what is recorded about the
  process: no command line, working directory or git provenance, and only numbers from a progress
  source (no step names or messages). It implies ``no_log`` and needs an explicit project. What is
  kept: the identity (PID, start time, host, boot), the parent PID, times, usage, the names and
  tags given, the completion record's path and its outcome. It sticks to the job's later attempts.
  See docs/confidentiality.md for what this does and does not protect against.
"""

from __future__ import annotations

import os
import re
import socket
import time

from . import _shim as proc
from . import states as S
from .util import read_json, write_json_atomic

CLK_TCK = os.sysconf("SC_CLK_TCK")
SHELLS = {"sh", "bash", "dash", "zsh", "ksh", "fish", "csh", "tcsh"}
WAITERS = {"sleep", "inotifywait", "tail", "timeout", "flock", "wait"}
INTERACTIVE = {"claude", "tmux: server", "tmux", "screen", "sshd", "ssh-agent", "gpg-agent", "systemd", "(sd-pam)",
               "conmon", "catatonit", "bwrap", "xdg-dbus-proxy", "dbus-daemon", "dbus-broker", "pipewire",
               "wireplumber", "vim", "nvim", "emacs", "nano", "less", "man", "htop", "top", "btop"}
_NOT_WORK_DIRS = ("/proc", "/sys", "/dev", "/run", "/app", "/usr", "/opt")


class AdoptError(Exception):
    pass


def _btime() -> float:
    with open("/proc/stat") as f:
        for line in f:
            if line.startswith("btime "):
                return float(line.split()[1])
    return 0.0


def _read(path: str) -> bytes | None:
    try:
        with open(path, "rb") as f:
            return f.read()
    except OSError:
        return None


def _link(path: str) -> str | None:
    try:
        return os.readlink(path)
    except OSError:
        return None


def inspect(pid: int) -> dict:
    """What /proc tells about one of our own processes. Raises AdoptError if it is not one."""
    st = proc.proc_stat(pid)
    if st is None or st[4] in ("Z", "X"):
        raise AdoptError(f"no running process {pid}")
    try:
        uid = os.stat(f"/proc/{pid}").st_uid
    except OSError:
        raise AdoptError(f"no running process {pid}") from None
    if uid != os.getuid():
        raise AdoptError(f"process {pid} belongs to another user (nodus observes only your own processes)")
    try:
        os.listdir(f"/proc/{pid}/fd")
    except PermissionError:
        raise AdoptError(f"cannot read process {pid}: permission denied (is /proc mounted with hidepid?)") from None
    except OSError:
        raise AdoptError(f"no running process {pid}") from None
    raw = _read(f"/proc/{pid}/cmdline") or b""
    argv = [a.decode(errors="replace") for a in raw.split(b"\0")[:-1]] if raw else []
    stat = _read(f"/proc/{pid}/stat") or b""
    comm = stat[stat.find(b"(") + 1: stat.rfind(b")")].decode(errors="replace")
    rest = stat[stat.rfind(b")") + 2:].split()
    info = {
        "pid": pid, "ppid": st[0], "pgid": st[1], "sid": st[2], "starttime": st[3],
        "boot_id": proc.boot_id(), "hostname": socket.gethostname(),
        "started_at": round(_btime() + st[3] / CLK_TCK, 3), "comm": comm, "argv": argv,
        "cwd": _link(f"/proc/{pid}/cwd"), "tty": int(rest[4]) if len(rest) > 4 else 0,
        "cpu_s": sum(int(x) for x in rest[11:13]) / CLK_TCK if len(rest) > 13 else 0.0,
        "stdout": _link(f"/proc/{pid}/fd/1"), "stderr": _link(f"/proc/{pid}/fd/2"),
    }
    cg = _read(f"/proc/{pid}/cgroup") or b""
    info["cgroup"] = next((ln[3:] for ln in cg.decode(errors="replace").splitlines() if ln.startswith("0::")), "")
    return info


def _is_file(target: str | None) -> bool:
    return bool(target) and target.startswith("/") and not target.startswith("/dev/") and os.path.isfile(target)


def logs_of(info: dict) -> list[str]:
    """Regular files the process writes its stdout/stderr to (stdout first)."""
    out = []
    for k in ("stdout", "stderr"):
        t = info.get(k)
        if _is_file(t) and t not in out:
            out.append(t)
    return out


def managed(store) -> dict[int, int]:
    """PIDs that belong to launched nodus jobs (supervisors, watchers, jobs, children) -> job id."""
    from .monitor import job_processes

    out: dict[int, int] = {}
    rows = store.db.execute("SELECT id FROM jobs WHERE kind='task' AND state IN (%s)"
                            % ",".join("?" * len(S.LAUNCHED)), tuple(S.LAUNCHED)).fetchall()
    for r in rows:
        adir = store.attempt_dir(r["id"], (store.attempts(r["id"]) or [0])[-1])
        sh = read_json(os.path.join(adir, "shim.json")) or {}
        if sh.get("observed"):  # only the observed process itself: its descendants are not nodus'
            out[sh["job"]["pid"]] = r["id"]
        else:
            for p in job_processes(store, r["id"]):
                out[p["pid"]] = r["id"]
        if sh.get("shim"):
            out[sh["shim"]["pid"]] = r["id"]
    return out


def _ancestors(pid: int) -> set[int]:
    out = set()
    while pid > 1:
        st = proc.proc_stat(pid)
        if st is None:
            break
        out.add(pid)
        pid = st[0]
    return out


def is_waiting(info: dict, kids: list[dict]) -> bool:
    """A shell whose only children wait (sleep, inotifywait...): probably a chain or wait loop."""
    if info["comm"] not in SHELLS or not kids:  # a shell without children is idle, not waiting
        return False
    return all(k["comm"] in WAITERS for k in kids)


def scan(store, pattern: str | None = None, everything: bool = False) -> list[dict]:
    """Our processes that nodus does not manage, as a forest (parents before children, 'depth').

    By default only likely work: processes started in a project directory (not ~ or /, where
    desktop programs run) that run in the background (no terminal, or re-parented), used a minute
    of CPU, or are scripts waiting to start a next step; never interactive shells and tools,
    desktop services (systemd units) or this command's own ancestors. Their whole subtrees come
    along (the steps a chain script runs)."""
    home = os.path.realpath(os.path.expanduser("~"))
    rx = re.compile(pattern) if pattern else None
    skip = set(managed(store)) | _ancestors(os.getpid())
    mypgid = os.getpgrp()
    infos: dict[int, dict] = {}
    for name in os.listdir("/proc"):
        if not name.isdigit():
            continue
        pid = int(name)
        if pid in skip:
            continue
        try:
            i = inspect(pid)
        except AdoptError:
            continue
        if not i["argv"]:  # kernel threads, zombies being reaped
            continue
        if i["pgid"] == mypgid:  # this command's own pipeline (`nodus adopt --scan | head`)
            continue
        if "/.claude/" in i["argv"][0] or os.path.basename(i["argv"][0]) == "claude":  # agent CLIs themselves
            continue
        i["children"] = []
        infos[pid] = i
    for i in infos.values():
        if i["ppid"] in infos:
            infos[i["ppid"]]["children"].append(i)
    user_mgr = {p for p, i in infos.items() if i["comm"] == "systemd"}

    def interesting(i: dict) -> bool:
        if everything:
            return True
        leaf = i["cgroup"].rstrip("/").rsplit("/", 1)[-1]
        if leaf.endswith(".service") or "nodus.slice" in i["cgroup"] or i["comm"] in INTERACTIVE:
            return False
        if i["tty"] and i["pid"] == i["sid"]:  # a terminal's interactive shell
            return False
        cwd = i["cwd"] or "/"
        if cwd in ("/", home) or cwd.startswith(_NOT_WORK_DIRS):
            return False
        orphan = i["ppid"] == 1 or i["ppid"] in user_mgr
        return orphan or not i["tty"] or i["cpu_s"] >= 60 or is_waiting(i, i["children"])

    keep = {p for p, i in infos.items() if interesting(i)}
    # a kept process brings its whole subtree (the steps a chain script is running)
    def add_tree(i):
        for k in i["children"]:
            keep.add(k["pid"])
            add_tree(k)
    for p in list(keep):
        add_tree(infos[p])
    if rx:
        hits = {p for p in keep if rx.search(" ".join(infos[p]["argv"]))}
        keep = {p for p in keep if p in hits or any(a in hits for a in _ancestors(p)) or
                any(d in hits for d, _ in proc.descendants(p))}
    out: list[dict] = []

    def walk(i, depth):
        i["depth"] = depth
        i["waiting"] = is_waiting(i, i["children"])
        out.append(i)
        for k in sorted(i["children"], key=lambda x: x["pid"]):
            if k["pid"] in keep:
                walk(k, depth + 1)

    for p in sorted(keep):
        if infos[p]["ppid"] not in keep:
            walk(infos[p], 0)
    return out


def parse_map(text: str | None, allowed: tuple[str, ...], what: str) -> dict | None:
    """'done=step,total=n_steps' -> {'done': 'step', 'total': 'n_steps'} (values: dotted paths)."""
    if not text:
        return None
    out = {}
    for part in text.split(","):
        k, sep, v = part.strip().partition("=")
        if not sep or not k or not v:
            raise AdoptError(f"{what}: give FIELD=PATH pairs separated by commas, not {part!r}")
        if k not in allowed:
            raise AdoptError(f"{what}: unknown field {k!r} (one of {', '.join(allowed)})")
        out[k] = v
    return out


PROGRESS_MAP_FIELDS = ("progress", "percent", "done", "total", "step", "message", "steps")


def check_progress(source: str | None = None, regex: str | None = None, file: str | None = None,
                   fmt: str | None = None, mapping: str | None = None) -> dict | None:
    """Validate a progress source: --progress-from tqdm, --progress-regex RE, or --progress-file
    PATH [--progress-format json|jsonl] [--progress-map FIELD=PATH,...]."""
    given = [x for x in (source, regex, file) if x]
    if len(given) > 1:
        raise AdoptError("give one progress source: --progress-from, --progress-regex or --progress-file")
    if mapping and not file:
        raise AdoptError("--progress-map goes with --progress-file")
    if source:
        if source != "tqdm":
            raise AdoptError(f"--progress-from: only 'tqdm' is known, not {source!r} (or use --progress-regex)")
        return {"kind": "tqdm"}
    if regex:
        try:
            rx = re.compile(regex)
        except re.error as e:
            raise AdoptError(f"--progress-regex: {e}") from None
        named = set(rx.groupindex)
        if not named and rx.groups == 0:
            raise AdoptError("--progress-regex needs groups: (?P<done>..)/(?P<total>..), (?P<pct>..) or (?P<frac>..)")
        if named and not named & {"done", "pct", "frac"}:
            raise AdoptError("--progress-regex: name a group done (with total), pct or frac")
        return {"kind": "regex", "regex": regex}
    if file:
        fmt = fmt or ("jsonl" if file.endswith((".jsonl", ".ndjson")) else "json")
        if fmt not in ("json", "jsonl"):
            raise AdoptError("--progress-format: json (a snapshot file) or jsonl (one event per line)")
        return {"kind": fmt, "path": os.path.abspath(file),
                "map": parse_map(mapping, PROGRESS_MAP_FIELDS, "--progress-map")}
    return None


def check_completion(path: str | None, mapping: str | None) -> dict | None:
    if mapping and not path:
        raise AdoptError("--completion-map goes with --completion-file")
    if not path:
        return None
    return {"path": os.path.abspath(path),
            "map": parse_map(mapping, ("exit_code", "status", "attempt_id"), "--completion-map") or {}}


def _note_root(store, key: str, add: bool) -> None:
    """observed.json: the processes being observed (pid:start), so each watcher can leave the
    others' subtrees out of its accounting. Entries of dead processes are dropped. Caller holds
    the store lock."""
    path = os.path.join(store.home, "observed.json")
    roots = read_json(path) or {}
    roots = {k: v for k, v in roots.items() if proc.is_alive(int(k.split(":")[0]), int(k.split(":")[1]))}
    if add:
        roots[key] = round(time.time(), 3)
    else:
        roots.pop(key, None)
    write_json_atomic(path, roots)


def find_external(store, project: str, external_id: str) -> int | None:
    for r in store.db.execute("SELECT id FROM jobs WHERE project=? AND kind='task'", (project,)):
        sp = store.spec(r["id"])
        if sp.get("observed") and sp.get("external_id") == external_id:
            return r["id"]
    return None


LOG_READING_PROGRESS = ("tqdm", "regex")  # progress sources that read the process's log
BLIND_DISPLAY = "(not recorded: adopted with --blind)"


MIN_SAMPLE_EVERY, MAX_SAMPLE_EVERY = 1.0, 3600.0  # seconds between usage samples of an observed tree


def adopt(store, pid: int, *, job=None, external_id=None, external_attempt=None, project=None, scope=None,
          name=None, tags=(), completion=None, log=None, progress=None, tier=None, dry_run=False,
          no_log=False, blind=False, sample_every=None):
    """Register an observation of running process *pid*: a new observed job, or the next attempt of
    one (*job*, or the observed job of this project with *external_id*). Writes only to *store*,
    starts nothing but the watcher, and runs no admission. Returns the job id (with *dry_run*, what
    would be recorded)."""
    from . import launch as L
    from . import policy
    from .jobspec import check_project, check_scope, default_project, task_spec

    policy.guard("registering an observation")
    if blind and log is not None:
        raise AdoptError("--blind never records a log; --log contradicts it")
    no_log = no_log or blind
    if no_log and log is not None:
        raise AdoptError("--no-log and --log contradict each other")
    info = inspect(pid)
    if pid in _ancestors(os.getpid()):
        raise AdoptError(f"process {pid} is this command or one of its parents")
    if not info["argv"]:
        raise AdoptError(f"process {pid} has no command line (a kernel thread or a zombie)")
    cwd = info["cwd"] or "/"
    from . import projects as P

    def floor(proj: str, explicit: bool) -> None:
        """Apply *proj*'s observe setting (a floor): at least that strict, never less."""
        nonlocal blind, no_log, setting
        level = P.observe_floor(store, proj)
        if level == "normal":
            return
        setting = f"{level} (project {proj}'s setting; nodus project show {proj})"
        if not explicit:
            raise AdoptError(f"project {proj!r} is observed {level} by default: pass -p {proj} to adopt into it "
                             "(a blind or no-log record is never inferred from a process's directory)")
        if log is not None:
            raise AdoptError(f"project {proj!r} is observed {level} by default (nodus project show {proj}): "
                             "it never records a log, so --log contradicts it")
        no_log = True
        blind = blind or level == "blind"

    setting = None
    if job is None:
        if blind and not project:
            raise AdoptError("--blind needs an explicit project (-p): the default comes from the process's directory")
        explicit = project is not None
        project = check_project(project or default_project(cwd))
        floor(project, explicit)
        if external_id is not None:
            job = find_external(store, project, str(external_id))
    owner = managed(store).get(pid)
    if owner is not None and owner != job:
        raise AdoptError(f"process {pid} is already observed or run as job {store.label(owner)}")
    if job is not None:
        spec = store.spec(job)
        if not spec.get("observed"):
            raise AdoptError(f"job {job} is not an observed job; only observed jobs take observed attempts")
        if setting is None:  # --job: its project is known and explicit
            floor(spec["project"], True)
            if P.observe_floor(store, spec["project"]) == "blind" and not (spec.get("observe") or {}).get("blind"):
                raise AdoptError(f"project {spec['project']!r} is now observed blind by default, but job {job} was not "
                                 "adopted blind: its earlier attempts recorded their commands (adopt into a new job)")
        if external_id is not None and spec.get("external_id") not in (None, str(external_id)):
            raise AdoptError(f"job {job} has external id {spec['external_id']!r}, not {external_id!r}")
        cur = store.refresh(job, spec)
        prev = (read_json(os.path.join(store.attempt_dir(job, cur["attempt"]), "shim.json")) or {}).get("job") \
            if cur.get("attempt") else None
        rewatch = cur["state"] == S.RUNNING_UNSUPERVISED and prev and prev.get("pid") == pid \
            and prev.get("starttime") == info["starttime"]
        if cur["state"] in S.LAUNCHED and not rewatch:
            raise AdoptError(f"job {job} is still observing a process ({cur['state']}); "
                             "a new attempt can be registered once that observation has ended or stopped")
        if external_attempt is not None:
            for n in store.attempts(job):
                la = read_json(os.path.join(store.attempt_dir(job, n), "launch.json")) or {}
                if str((la.get("adopt") or {}).get("external_attempt")) == str(external_attempt):
                    raise AdoptError(f"attempt {external_attempt!r} of job {job} is already registered (attempt {n})")
        obs = dict(spec.get("observe") or {})
        if completion is not None:
            obs["completion"] = completion
        if progress is not None:
            obs["progress"] = progress
        if blind and not obs.get("blind"):
            raise AdoptError(f"job {job} was not adopted with --blind; its earlier attempts already recorded "
                             "their commands (adopt into a new job instead)")
        blind = bool(obs.get("blind"))
        if blind:
            no_log = True
        if obs.get("no_log") and log is not None:
            raise AdoptError(f"job {job} was adopted with --no-log: its attempts never record a log")
        if log is not None:
            obs["log"] = os.path.abspath(log)
        if no_log:
            obs.update(no_log=True, log=None)
        if sample_every is not None:
            obs["sample_every"] = sample_every
        project = spec["project"]
    else:
        obs = {"completion": completion, "progress": progress, "log": os.path.abspath(log) if log else None,
               **({"no_log": True} if no_log else {}), **({"blind": True} if blind else {}),
               **({"sample_every": sample_every} if sample_every is not None else {})}
    if obs.get("sample_every") is not None:
        se = obs["sample_every"]
        if isinstance(se, bool) or not isinstance(se, (int, float)) or not MIN_SAMPLE_EVERY <= se <= MAX_SAMPLE_EVERY:
            raise AdoptError(f"--sample-every must be between {MIN_SAMPLE_EVERY:g} s and {MAX_SAMPLE_EVERY / 60:g} min, "
                             f"not {se!r}")
    no_log = bool(obs.get("no_log"))
    if no_log and (obs.get("progress") or {}).get("kind") in LOG_READING_PROGRESS:
        raise AdoptError(f"--progress-{'from tqdm' if obs['progress']['kind'] == 'tqdm' else 'regex'} reads the "
                         "process's log, which --no-log keeps nodus from opening; use --progress-file instead")
    logs = [] if no_log else [obs["log"]] if obs.get("log") else logs_of(info)
    if obs.get("log") and not os.path.isfile(obs["log"]):
        raise AdoptError(f"--log: no such file {obs['log']}")
    record = {"pid": pid, "starttime": info["starttime"], "boot_id": info["boot_id"], "hostname": info["hostname"],
              "started_at": info["started_at"], "ppid": info["ppid"],
              "argv": [] if blind else info["argv"], "cwd": None if blind else cwd, "blind": blind,
              "completion": obs.get("completion"), "progress": obs.get("progress"),
              "log": logs[0] if logs else None, "logs": logs, "output": None if no_log else info["stdout"],
              "no_log": no_log, **({"sample_every": float(obs["sample_every"])} if obs.get("sample_every") else {}),
              "external_attempt": str(external_attempt) if external_attempt is not None else None,
              "project": project, "observed_at": round(time.time(), 3)}
    if job is None:
        scope = check_scope(scope)
        if blind:  # nothing of the command or its directory, not even through git provenance
            spec = task_spec(argv=[], display=BLIND_DISPLAY, cwd=None, project=project, scope=scope, name=name,
                             tags=tags, when=None, tier=tier, env={}, slots=0, git_cache={None: None})
            spec["provenance"].update(executable=None, git=None)
        else:
            display = " ".join(_quote(a) for a in info["argv"])
            spec = task_spec(argv=info["argv"], display=display, cwd=cwd, project=project, scope=scope, name=name,
                             tags=tags, when=None, tier=tier, env={}, slots=0)
        spec.update(observed=True, observe=obs, external_id=str(external_id) if external_id is not None else None)
    if dry_run:
        return {"spec": spec, "attempt": record, "new_job": job is None, "setting": setting}
    with store.lock():
        if not proc.is_alive(pid, info["starttime"]):
            raise AdoptError(f"process {pid} ended while it was being registered")
        jid = job if job is not None else store.create_job(spec)
        record["opaque"] = store.opaque(jid)
        _note_root(store, f"{pid}:{info['starttime']}", add=True)
        n = L.launch(store, jid, store.spec(jid), observe=record)
        store.add_event(jid, "observing", attempt=n, pid=pid, starttime=info["starttime"],
                        boot_id=info["boot_id"], hostname=info["hostname"], external_attempt=record["external_attempt"])
        store.refresh(jid)
    deadline = time.monotonic() + 10  # wait for the watcher to record itself; no admission tick
    while time.monotonic() < deadline and store.refresh(jid)["state"] == S.STARTING:
        time.sleep(0.05)
    return jid


def observation(store, job_id: int) -> dict:
    """What nodus knows about an observed job: identity of each attempt, ancestry, liveness,
    accounting, outcome. Read-only (no admission)."""
    spec = store.spec(job_id)
    if not spec.get("observed"):
        raise AdoptError(f"job {job_id} is not an observed job")
    st = store.refresh(job_id, spec)
    others = {}
    for r in store.db.execute("SELECT id FROM jobs WHERE kind='task' AND id != ?", (job_id,)):
        if store.spec(r["id"]).get("observed"):
            for n in store.attempts(r["id"]):
                j = (read_json(os.path.join(store.attempt_dir(r["id"], n), "shim.json")) or {}).get("job") or {}
                if j.get("pid"):
                    others[(j["pid"], j.get("starttime"))] = r["id"]
    attempts = []
    for n in store.attempts(job_id):
        adir = store.attempt_dir(job_id, n)
        la = (read_json(os.path.join(adir, "launch.json")) or {}).get("adopt") or {}
        sh = read_json(os.path.join(adir, "shim.json")) or {}
        ex = read_json(os.path.join(adir, "exit.json"))
        us = read_json(os.path.join(adir, "usage.json")) or (ex or {}).get("observed_usage") or {}
        pid, start = la.get("pid"), la.get("starttime")
        ppid = (sh.get("job") or {}).get("ppid") or la.get("ppid")
        pst = proc.starttime(ppid) if ppid else None
        parent_job = next((j for (p, s_), j in others.items() if p == ppid and s_ == pst), None)
        alive = proc.is_alive(pid, start) if pid else False
        attempts.append({
            "attempt": n, "external_attempt": la.get("external_attempt"), "pid": pid, "starttime": start,
            "hostname": la.get("hostname"), "boot_id": la.get("boot_id"), "started_at": la.get("started_at"),
            "process_alive": alive, "watched": bool(sh) and ex is None,
            "parent": {"pid": ppid, "observed_job": parent_job} if ppid else None,
            "children_alive": len(proc.descendants(pid)) if alive else 0,
            "outcome": (S_OUTCOME.get(st.get("termination")) if n == st.get("attempt") and ex else None),
            "usage": {k: us.get(k) for k in ("cpu_s", "max_rss_kb", "accounting", "why", "processes_seen",
                                             "excluded_observed") if k in us} or {"accounting": "unavailable"},
        })
    return {"job": job_id, "ref": store.ref_of(job_id), "external_id": spec.get("external_id"),
            "state": st["state"], "evidence": st.get("evidence"), "attempts": attempts,
            "dependencies": "none: observed jobs are never dependencies of other jobs",
            "completion": (spec.get("observe") or {}).get("completion"),
            "log": "not recorded (--no-log)" if (spec.get("observe") or {}).get("no_log") else "recorded if found",
            "blind": bool((spec.get("observe") or {}).get("blind")),
            "progress_source": ((spec.get("observe") or {}).get("progress") or {}).get("kind")}


S_OUTCOME = {"completed": "completed (owner's record)", "failed": "failed (owner's record)",
             "checkpoint": "stopped at a checkpoint (owner's record)", "retry": "to be retried (owner's record)",
             "observation_ended": "observation ended (no outcome evidence)", "unwatched": "ended while unwatched",
             "reboot": "host rebooted while observed", "unobserved": "observation removed"}


def observations(store, project: str | None = None, active: bool = False) -> list[dict]:
    """Observed jobs (optionally of one project, or only those still being watched)."""
    q = "SELECT id FROM jobs WHERE kind='task' AND archived=0" + (" AND project=?" if project else "")
    out = []
    for r in store.db.execute(q, (project,) if project else ()):
        sp = store.spec(r["id"])
        if not sp.get("observed"):
            continue
        o = observation(store, r["id"])
        if active and o["state"] not in S.LAUNCHED:
            continue
        out.append(o)
    return out


def _quote(a: str) -> str:
    import shlex

    return shlex.quote(a)
