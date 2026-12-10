"""Observing processes nodus did not start (``nodus adopt``).

An observed process stays its owner's. nodus records it as a job and runs a *watcher* beside it
(the shim in watch mode), which only reads /proc and files. Nothing in nodus ever signals,
cancels, restarts, renices, reparents or limits it or its descendants: ``cancel`` refuses (for any
caller, bulk or project-wide), ``rerun`` refuses, and ``unobserve`` only stops the watcher. It takes
no slots unless asked (``slots``) and never takes named resources.

* **Identity:** host, boot id, PID and start time, so a reused PID is never mistaken for it.
* **Attempts:** each observed PID is an attempt of the job; after an externally managed resume
  (a new PID continuing from a checkpoint), ``adopt NEW_PID --job JOB`` adds the next attempt.
* **Outcome:** only explicit evidence decides it: a completion record (a JSON file with an exit code
  or status) or a success check (a shell command run when the process ends). A process that just
  disappears ends ``unknown`` (``nodus resolve`` records what happened).
* **Progress** comes from what the process already produces: its log (tqdm, a regex), a JSON
  snapshot file or a JSONL events file, with fields mapped to nodus' own.
"""

from __future__ import annotations

import os
import re
import socket
import time

from . import _shim as proc
from . import states as S
from .util import read_json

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
    return {"path": os.path.abspath(path), "map": parse_map(mapping, ("exit_code", "status"), "--completion-map") or {}}


def adopt(store, pid: int, *, job=None, project=None, scope=None, name=None, tags=(), when=(), after=(),
          check=None, completion=None, log=None, progress=None, tier=None, slots=0, dry_run=False):
    """Observe running process *pid* as a job (or, with *job*, as the next attempt of that observed
    job: a resumed run). Returns the job id (with *dry_run*, what would be recorded)."""
    from . import launch as L
    from . import policy
    from .jobspec import (build_condition, check_project, check_scope, default_project, store_resolver,
                          task_spec)
    from .scheduler import tick

    policy.guard("adopting a process")
    info = inspect(pid)
    if pid in _ancestors(os.getpid()):
        raise AdoptError(f"process {pid} is this command or one of its parents")
    owner = managed(store).get(pid)
    if owner is not None and owner != job:
        raise AdoptError(f"process {pid} already belongs to job {store.label(owner)}")
    if not info["argv"]:
        raise AdoptError(f"process {pid} has no command line (a kernel thread or a zombie)")
    cwd = info["cwd"] or "/"
    if job is not None:
        spec = store.spec(job)
        if not spec.get("observed"):
            raise AdoptError(f"job {job} is not an observed job; --job adds an observed attempt to one")
        cur = store.refresh(job, spec)
        prev = (read_json(os.path.join(store.attempt_dir(job, cur["attempt"]), "shim.json")) or {}).get("job") \
            if cur.get("attempt") else None
        rewatch = cur["state"] == S.RUNNING_UNSUPERVISED and prev and prev.get("pid") == pid \
            and prev.get("starttime") == info["starttime"]
        if cur["state"] in S.LAUNCHED and not rewatch:
            raise AdoptError(f"job {job} is still observing a process ({cur['state']}); "
                             "a new attempt can start once it has ended or stopped being watched")
        obs = dict(spec.get("observe") or {})
        if check is not None:
            obs["check"] = check
        if completion is not None:
            obs["completion"] = completion
        if progress is not None:
            obs["progress"] = progress
        if log is not None:
            obs["log"] = os.path.abspath(log)
    else:
        obs = {"check": check or None, "completion": completion, "progress": progress,
               "log": os.path.abspath(log) if log else None}
    logs = [obs["log"]] if obs.get("log") else logs_of(info)
    if obs.get("log") and not os.path.isfile(obs["log"]):
        raise AdoptError(f"--log: no such file {obs['log']}")
    record = {"pid": pid, "starttime": info["starttime"], "boot_id": info["boot_id"], "hostname": info["hostname"],
              "started_at": info["started_at"], "ppid": info["ppid"], "argv": info["argv"], "cwd": cwd,
              "check": obs.get("check"), "completion": obs.get("completion"), "progress": obs.get("progress"),
              "log": logs[0] if logs else None, "logs": logs, "output": info["stdout"],
              "observed_at": round(time.time(), 3)}
    if job is None:
        project = check_project(project or default_project(cwd))
        scope = check_scope(scope)
        cond = build_condition(list(when), list(after), store_resolver(store, project, scope))
        display = " ".join(_quote(a) for a in info["argv"])
        spec = task_spec(argv=info["argv"], display=display, cwd=cwd, project=project, scope=scope, name=name,
                         tags=tags, when=cond, tier=tier, env={}, slots=slots)
        spec.update(observed=True, observe=obs)
    if dry_run:
        return {"spec": spec, "attempt": record, "new_job": job is None}
    with store.lock():  # nothing else launches it: the tick never admits observed jobs
        if not proc.is_alive(pid, info["starttime"]):
            raise AdoptError(f"process {pid} ended while it was being adopted")
        jid = job if job is not None else store.create_job(spec)
        n = L.launch(store, jid, store.spec(jid), observe=record)
        store.add_event(jid, "observing", attempt=n, pid=pid, starttime=info["starttime"],
                        boot_id=info["boot_id"], hostname=info["hostname"])
        store.refresh(jid)
    deadline = time.monotonic() + 10  # wait for the watcher to record itself
    while time.monotonic() < deadline and store.refresh(jid)["state"] == S.STARTING:
        time.sleep(0.05)
    tick(store)
    return jid


def _quote(a: str) -> str:
    import shlex

    return shlex.quote(a)
