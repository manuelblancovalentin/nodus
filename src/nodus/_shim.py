"""Per-attempt supervisor ("shim").

Run as ``python -I /path/to/_shim.py <attempt_dir>``. It must stay **standard-library only**
and self-contained: it is executed in isolated mode so nothing in the job's environment or
working directory can shadow its imports, and other nodus modules import the /proc helpers
defined here.

Responsibilities:

* become a child subreaper, so every orphaned descendant of the job is re-parented to the
  shim and can be reaped (exact CPU accounting) and found again (containment);
* start the job in its own session, with stdout/stderr appended to the attempt's log and
  the environment read from a 0600 ``env.json`` that is deleted as soon as the job starts;
* write ``shim.json`` (identities of shim and job) and, at the end, ``exit.json`` (status,
  accounting, termination reason), both atomically;
* stop the whole tree on SIGTERM/SIGINT/SIGHUP or on the time limit: forward the stop
  signal, wait ``grace`` seconds, then SIGKILL every remaining descendant;
* by default, kill descendants left behind after the job's main process exits.

Signals are only ever sent to processes that are descendants of the shim, verified through a
pidfd whose start time matches what /proc reported, so a recycled PID is never signalled.
"""

from __future__ import annotations

import json
import os
import resource
import signal
import socket
import subprocess
import sys
import threading
import time

SCHEMA = 1
PR_SET_CHILD_SUBREAPER = 36


# --------------------------------------------------------------------------- /proc helpers


def boot_id() -> str:
    try:
        with open("/proc/sys/kernel/random/boot_id") as f:
            return f.read().strip()
    except OSError:
        return ""


def proc_stat(pid: int):
    """Return (ppid, pgid, sid, starttime_ticks, state) for *pid*, or None if it is gone."""
    try:
        with open(f"/proc/{pid}/stat", "rb") as f:
            data = f.read()
    except OSError:
        return None
    # comm may contain spaces and parentheses: split on the *last* ')'.
    rest = data[data.rfind(b")") + 2 :].split()
    try:
        return (int(rest[1]), int(rest[2]), int(rest[3]), int(rest[19]), rest[0].decode())
    except (IndexError, ValueError):
        return None


def starttime(pid: int):
    st = proc_stat(pid)
    return None if st is None else st[3]


def is_alive(pid: int, start: int | None) -> bool:
    """True if *pid* exists, is not a zombie, and (when given) has start time *start*."""
    st = proc_stat(pid)
    if st is None or st[4] in ("Z", "X"):
        return False
    return start is None or st[3] == start


def descendants(root: int) -> list[tuple[int, int]]:
    """All live descendants of *root* as (pid, starttime), parents before children."""
    children: dict[int, list[tuple[int, int]]] = {}
    for name in os.listdir("/proc"):
        if not name.isdigit():
            continue
        st = proc_stat(int(name))
        if st is None or st[4] in ("Z", "X"):
            continue
        children.setdefault(st[0], []).append((int(name), st[3]))
    out, todo = [], [root]
    while todo:
        for pid, start in children.get(todo.pop(), ()):
            out.append((pid, start))
            todo.append(pid)
    return out


def children(pid: int) -> list[int] | None:
    """Direct children of *pid*, from each of its threads' ``/proc/PID/task/TID/children``: a cost
    in the size of the tree, not of the machine. ``[]`` if it is gone; None if the kernel has no
    such file (built without CONFIG_PROC_CHILDREN). A child exiting meanwhile can be missed, so
    this serves read-only sampling, never signalling (``descendants`` scans all of /proc)."""
    try:
        tids = os.listdir(f"/proc/{pid}/task")
    except OSError:
        return []
    out: list[int] = []
    for t in tids:
        try:
            with open(f"/proc/{pid}/task/{t}/children", "rb") as f:
                out += [int(x) for x in f.read().split()]
        except FileNotFoundError:
            if not os.path.exists(f"/proc/{pid}/task/{t}"):
                continue  # the thread ended
            return None  # the file does not exist on this kernel
        except (OSError, ValueError):
            continue
    return out


def signal_verified(pid: int, start: int | None, sig: int) -> bool:
    """Send *sig* to *pid* only if it still is the process that started at *start*.

    A pidfd pins the process; re-reading the start time after opening it proves the pidfd
    refers to the process we meant, so a PID recycled in between can never be signalled.
    """
    if not hasattr(os, "pidfd_open"):
        if start is not None and starttime(pid) != start:
            return False
        try:
            os.kill(pid, sig)
            return True
        except OSError:
            return False
    try:
        fd = os.pidfd_open(pid)
    except OSError:
        return False
    try:
        if start is not None and starttime(pid) != start:
            return False
        signal.pidfd_send_signal(fd, sig)
        return True
    except OSError:
        return False
    finally:
        os.close(fd)


def own_cgroup() -> str | None:
    try:
        with open("/proc/self/cgroup") as f:
            for line in f:
                if line.startswith("0::"):
                    return line[3:].strip()
    except OSError:
        pass
    return None


def read_cgroup_stats(cg: str | None) -> dict | None:
    if not cg:
        return None
    base = "/sys/fs/cgroup" + cg
    out: dict = {"path": cg}
    try:
        with open(base + "/cpu.stat") as f:
            for line in f:
                k, _, v = line.partition(" ")
                if k in ("usage_usec", "user_usec", "system_usec"):
                    out[k] = int(v)
    except OSError:
        return None
    for name, key in (("memory.peak", "memory_peak_bytes"),):
        try:
            with open(base + "/" + name) as f:
                out[key] = int(f.read().strip())
        except (OSError, ValueError):
            pass
    return out


def read_oom_kills(cg: str | None) -> int | None:
    """How many processes the kernel's OOM killer killed in cgroup *cg* (memory.events), or None."""
    if not cg:
        return None
    try:
        with open("/sys/fs/cgroup" + cg + "/memory.events") as f:
            for line in f:
                k, _, v = line.partition(" ")
                if k == "oom_kill":
                    return int(v)
    except (OSError, ValueError):
        return None
    return 0


def read_json(path: str):
    try:
        with open(path) as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


def write_json_atomic(path: str, obj: dict, mode: int = 0o644, durable: bool = True) -> None:
    """Write *obj* to *path* atomically (a reader sees the old file or the new one). *durable*:
    also survive a crash (fsync of the file and its directory); a snapshot rewritten every few
    seconds skips that."""
    tmp = f"{path}.tmp.{os.getpid()}"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, mode)
    try:
        os.write(fd, (json.dumps(obj, indent=1, sort_keys=True) + "\n").encode())
        if durable:
            os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(tmp, path)
    if not durable:
        return
    try:
        dfd = os.open(os.path.dirname(path) or ".", os.O_RDONLY)
        try:
            os.fsync(dfd)
        finally:
            os.close(dfd)
    except OSError:
        pass


def _set_subreaper() -> bool:
    try:
        import ctypes

        libc = ctypes.CDLL(None, use_errno=True)
        return libc.prctl(PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) == 0
    except Exception:
        return False


# --------------------------------------------------------------------------- supervisor


TIMES = "progress.times"  # beside progress.jsonl: "SIZE TIME" when the file had grown to SIZE bytes


class ProgressClock:
    """Notes when lines arrive in the job's progress file, for lines that carry no time of their own
    (``echo 'train 3/10' >> $NODUS_PROGRESS``): every few seconds, if the file grew, one line
    "SIZE TIME" in progress.times. A reader gives each untimed line the time of the first note
    that covers it: when it was written, to within one interval. The interval grows with the run
    (2 s at first, at most 30 s), so a long job writes a few thousand short lines."""

    def __init__(self, adir: str):
        self.path = os.path.join(adir, "progress.jsonl")
        self.out = os.path.join(adir, TIMES)
        self.size = 0
        self.t0 = time.monotonic()
        self.done = threading.Event()
        self.thread = threading.Thread(target=self._run, name="progress-clock", daemon=True)

    def start(self) -> None:
        self.thread.start()

    def stop(self) -> None:
        self.done.set()
        self.thread.join(timeout=2)
        self.note()  # the last lines

    def note(self) -> None:
        try:
            size = os.stat(self.path).st_size
        except OSError:
            return
        if size > self.size:
            self.size = size
            _append(self.out, f"{size} {time.time():.3f}\n")
        elif size < self.size:  # truncated or replaced: start again
            self.size = size

    def _run(self) -> None:
        while not self.done.wait(min(30.0, max(2.0, (time.monotonic() - self.t0) / 120))):
            self.note()


class Shim:
    def __init__(self, adir: str):
        self.adir = adir
        with open(os.path.join(adir, "launch.json")) as f:
            self.launch = json.load(f)
        self.grace = float(self.launch.get("grace", 30))
        self.leftover_grace = float(self.launch.get("leftover_grace", 2))
        self.allow_daemons = bool(self.launch.get("allow_daemons", False))
        self.me = os.getpid()
        self.child: subprocess.Popen | None = None
        self.child_start: int | None = None
        self.termination = "exit"
        self.stop_signal: str | None = None
        self.stopping = False
        self.deadlines: dict[str, float] = {}
        self.killed_leftovers = 0
        self.cpu_used: float | None = None

    # ---- timers (one SIGALRM multiplexes the time limit and the kill escalation)
    def _arm(self) -> None:
        if not self.deadlines:
            signal.setitimer(signal.ITIMER_REAL, 0)
            return
        delay = max(0.001, min(self.deadlines.values()) - time.monotonic())
        signal.setitimer(signal.ITIMER_REAL, delay)

    def _on_alarm(self, signum, frame) -> None:
        now = time.monotonic()
        due = [k for k, t in self.deadlines.items() if t <= now]
        for k in due:
            del self.deadlines[k]
        if "time_limit" in due:
            self.request_stop("time_limit", None)
        if "cpu_check" in due:
            self._cpu_check()
        if "kill" in due:
            self.kill_tree(signal.SIGKILL)
        self._arm()

    def _on_stop_signal(self, signum, frame) -> None:
        self.request_stop("stop_signal", signal.Signals(signum).name)

    # ---- stopping
    def signal_tree(self, sig: int) -> int:
        n = 0
        if self.child is not None and self.child.returncode is None:
            # Process group first: reaches the job even before /proc shows it as our child.
            try:
                os.killpg(self.child.pid, sig)
            except OSError:
                pass
        for pid, start in descendants(self.me):
            if signal_verified(pid, start, sig):
                n += 1
        return n

    def kill_tree(self, sig: int = signal.SIGKILL) -> int:
        total = 0
        for _ in range(50):  # repeat: a process may fork while we are killing
            n = self.signal_tree(sig)
            total += n
            if n == 0:
                break
            time.sleep(0.01)
        return total

    def request_stop(self, reason: str, signame: str | None) -> None:
        if self.stopping:
            if signame:  # a second stop request: escalate now
                self.deadlines["kill"] = time.monotonic()
                self._arm()
            return
        self.stopping = True
        self.termination = reason
        self.stop_signal = signame
        if self.child is None:
            return  # not started yet; main() checks self.stopping after spawning
        self.signal_tree(signal.SIGTERM)
        self.deadlines["kill"] = time.monotonic() + self.grace
        self._arm()

    # ---- resource limits (launch.json "limits": cpu_limit, memory_max, cpus, pin_cpus)
    def tree_cpu(self) -> float:
        """CPU seconds of the job's whole process tree so far, the supervisor's own left out.

        systemd tier: the unit's cgroup (exact). Detached: the processes this supervisor reaped
        (RUSAGE_CHILDREN), plus each live descendant's own and reaped children's time from /proc.
        As a subreaper it gets orphans back, so each CPU-second counts once; a child whose parent
        ignores SIGCHLD is missed."""
        ru_s = resource.getrusage(resource.RUSAGE_SELF)
        if self.launch.get("tier") == "systemd":
            cg = read_cgroup_stats(own_cgroup())
            if cg and "usage_usec" in cg:
                return max(0.0, cg["usage_usec"] / 1e6 - (ru_s.ru_utime + ru_s.ru_stime))
        ru = resource.getrusage(resource.RUSAGE_CHILDREN)
        total, tck = ru.ru_utime + ru.ru_stime, os.sysconf("SC_CLK_TCK")
        for pid, _ in descendants(self.me):
            try:
                with open(f"/proc/{pid}/stat", "rb") as f:
                    rest = f.read().rsplit(b")", 1)[1].split()
                total += (int(rest[11]) + int(rest[12]) + int(rest[13]) + int(rest[14])) / tck
            except (OSError, IndexError, ValueError):
                pass
        return total

    def _cpu_check(self) -> None:
        """Stop the job once its tree has used its CPU-time limit. The next check comes when the
        limit could first be reached (what is left / the CPUs the job may use), between 1 s and 60 s."""
        lim = (self.launch.get("limits") or {}).get("cpu_limit")
        if not lim or self.stopping or self.child is None:
            return
        used = self.tree_cpu()
        self.cpu_used = used
        if used >= lim:
            self.request_stop("cpu_limit", None)
            return
        limits = self.launch.get("limits") or {}
        n = limits.get("cpus") or len(limits.get("pin_cpus") or []) or len(os.sched_getaffinity(0)) or 1
        self.deadlines["cpu_check"] = time.monotonic() + min(60.0, max(1.0, (lim - used) / n))

    def _preexec(self):
        """Run in the child before exec: pinning (the detached tier has no unit to do it), and a
        raised oom_score_adj under a memory limit, so the kernel picks the job, not its supervisor
        (raising needs no privilege)."""
        limits = self.launch.get("limits") or {}
        if not limits.get("pin_cpus") and "memory_max" not in limits:
            return None

        def pre():
            if limits.get("pin_cpus"):
                os.sched_setaffinity(0, limits["pin_cpus"])
            if "memory_max" in limits:
                try:
                    with open("/proc/self/oom_score_adj", "w") as f:
                        f.write("500")
                except OSError:
                    pass
        return pre

    # ---- main
    def run(self) -> int:
        subreaper = _set_subreaper()
        for s in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
            signal.signal(s, self._on_stop_signal)
        signal.signal(signal.SIGALRM, self._on_alarm)

        env_path = os.path.join(self.adir, "env.json")
        try:
            with open(env_path) as f:
                env = json.load(f)
        except OSError:
            env = dict(os.environ)
        log_path = os.path.join(self.adir, self.launch.get("log", "output.log"))
        log_fd = os.open(log_path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o640)

        started_at = time.time()
        t0 = time.monotonic()
        try:
            self.child = subprocess.Popen(
                self.launch["argv"],
                cwd=self.launch.get("cwd") or None,
                env=env,
                stdin=subprocess.DEVNULL,
                stdout=log_fd,
                stderr=log_fd,
                start_new_session=True,
                close_fds=True,
                preexec_fn=self._preexec(),
            )
        except (OSError, subprocess.SubprocessError) as e:
            os.close(log_fd)
            _unlink(env_path)
            msg = f"nodus: cannot execute {self.launch['argv'][0]!r}: {getattr(e, 'strerror', None) or e}\n"
            _append(log_path, msg)
            write_json_atomic(
                os.path.join(self.adir, "exit.json"),
                {
                    "schema": SCHEMA,
                    "status": "exec_failed",
                    "error": f"{type(e).__name__}: {e}",
                    "exit_code": None,
                    "signal": None,
                    "termination": "exec_failed",
                    "started_at": started_at,
                    "ended_at": time.time(),
                },
            )
            return 127 if isinstance(e, FileNotFoundError) else 126
        os.close(log_fd)
        _unlink(env_path)  # secrets never stay on disk longer than needed
        self.child_start = starttime(self.child.pid)

        write_json_atomic(
            os.path.join(self.adir, "shim.json"),
            {
                "schema": SCHEMA,
                "boot_id": boot_id(),
                "hostname": socket.gethostname(),
                "shim": {"pid": self.me, "starttime": starttime(self.me)},
                "job": {"pid": self.child.pid, "starttime": self.child_start, "pgid": self.child.pid},
                "cgroup": own_cgroup(),
                "subreaper": subreaper,
                "started_at": started_at,
            },
        )

        clock = ProgressClock(self.adir)
        clock.start()

        if self.launch.get("time_limit"):
            self.deadlines["time_limit"] = t0 + float(self.launch["time_limit"])
            self._arm()
        if (self.launch.get("limits") or {}).get("cpu_limit"):
            self._cpu_check()
            self._arm()
        if self.stopping:  # a stop arrived while we were spawning
            self.stopping = False
            self.request_stop(self.termination, self.stop_signal)

        main_status = None
        while True:
            try:
                pid, status, _ru = os.wait4(-1, 0)
            except ChildProcessError:
                break
            if pid == self.child.pid:
                main_status = status
                self.child.returncode = _decode(status)[0] or 0  # keep Popen quiet
                ended_main = time.monotonic()
                if not self.allow_daemons:
                    left = descendants(self.me)
                    if left:
                        self.killed_leftovers = len(left)
                        self.signal_tree(signal.SIGTERM)
                        self.deadlines["kill"] = time.monotonic() + min(self.grace, self.leftover_grace)
                        self._arm()
                else:
                    break  # leave daemons running; they are re-parented on our exit

        self.deadlines.clear()
        self._arm()
        clock.stop()
        wall = (ended_main if main_status is not None else time.monotonic()) - t0
        ru_c = resource.getrusage(resource.RUSAGE_CHILDREN)
        ru_s = resource.getrusage(resource.RUSAGE_SELF)
        code, sig = _decode(main_status) if main_status is not None else (None, None)
        cg = read_cgroup_stats(own_cgroup()) if self.launch.get("tier") == "systemd" else None
        limits = dict(self.launch.get("limits") or {})
        oom = read_oom_kills(own_cgroup()) if cg is not None else None
        if cg is not None and oom:
            cg["oom_kills"] = oom  # with or without a limit: the box itself may have run out
        if limits:
            if "cpu_limit" in limits:
                limits["cpu_used_s"] = round(self.tree_cpu(), 3)
            if oom:
                limits["oom_kills"] = oom
                # the limit killed it: the main process died of SIGKILL or failed after a kill in its tree
                if "memory_max" in limits and self.termination == "exit" and main_status is not None \
                        and (_decode(main_status)[1] == signal.SIGKILL or _decode(main_status)[0] not in (0, None)):
                    self.termination = "memory_limit"
        if cg is not None:
            cg["shim_cpu_s"] = ru_s.ru_utime + ru_s.ru_stime
            if "usage_usec" in cg:
                cg["job_cpu_s"] = max(0.0, cg["usage_usec"] / 1e6 - cg["shim_cpu_s"])
        # Numbers only, apart from exit.json: what `nodus blinded` may show of an ended job without
        # opening the exit record (exit code, signal and termination can carry an outcome).
        exact = cg is not None and cg.get("job_cpu_s") is not None
        try:
            write_json_atomic(os.path.join(self.adir, "usage.json"), {
                "cpu_s": round(cg["job_cpu_s"] if exact else ru_c.ru_utime + ru_c.ru_stime, 3),
                "max_rss_kb": (cg.get("memory_peak_bytes") // 1024 if exact and cg.get("memory_peak_bytes")
                               else ru_c.ru_maxrss),
                "accounting": "exact (cgroup)" if exact else "rusage (the job's reaped processes)",
                "final": True})
        except OSError:
            pass
        write_json_atomic(
            os.path.join(self.adir, "exit.json"),
            {
                "schema": SCHEMA,
                "status": "signaled" if sig else "exited",
                "exit_code": code,
                "signal": signal.Signals(sig).name if sig else None,
                "termination": self.termination,
                "stop_signal": self.stop_signal,
                "started_at": started_at,
                "ended_at": time.time(),
                "wall_s": round(wall, 6),
                "rusage": {
                    "user_s": ru_c.ru_utime,
                    "sys_s": ru_c.ru_stime,
                    "maxrss_kb": ru_c.ru_maxrss,
                },
                "cgroup": cg,
                **({"limits": limits} if limits else {}),
                "leftovers_killed": self.killed_leftovers,
                "allow_daemons": self.allow_daemons,
            },
        )
        self._run_on_exit()
        if self.launch.get("tier") == "systemd":
            return 0  # exit.json is the truth; a clean unit exit lets systemd garbage-collect it
        if sig:
            return 128 + sig
        return code if code is not None else 1

    def _run_on_exit(self) -> None:
        _run_on_exit(self.launch)


def _run_on_exit(launch: dict) -> None:
    """Start the admission tick (detached) so dependents of this job can start."""
    cmd = launch.get("on_exit")
    if not cmd:
        return
    try:
        subprocess.Popen(cmd, cwd="/", start_new_session=True, stdin=subprocess.DEVNULL,
                         stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, close_fds=True)
    except OSError:
        pass  # every nodus command also ticks; this is only the fast path


# --------------------------------------------------------------------------- watch mode (observed)
#
# `nodus adopt` observes a process nodus did not start. The watcher below never signals, stops,
# renices, reparents or otherwise touches that process or its descendants: it only reads /proc and
# files. When asked to stop (unobserve, a unit stop, shutdown) it simply stops watching.


_SCALE = {"": 1, "k": 1e3, "M": 1e6, "G": 1e9, "T": 1e12}
# tqdm: "desc:  45%|████▌     | 45/100 [00:10<00:12, 4.5it/s]" (counts may be scaled: 1.2k/10k)
_TQDM = r"(?:([^\r\n|]*?):\s*)?(\d{1,3})%\|[^\r\n|]*\|\s*(\d+(?:\.\d+)?)([kMGT]?)/(\d+(?:\.\d+)?)([kMGT]?)"
PROGRESS_FIELDS = ("progress", "percent", "done", "total", "step", "message", "steps")
_OK = {"succeeded", "success", "successful", "ok", "completed", "complete", "done", "finished", "passed", "pass", "passing"}
_BAD = {"failed", "failure", "fail", "error", "errored", "crashed", "aborted", "killed", "cancelled", "canceled"}


def _cpu_rss(pid: int):
    """(own cpu seconds, rss bytes) of one process, or None. Children's time (cutime/cstime) is
    left out: children are sampled on their own, so a parent and a child observed separately are
    never counted twice."""
    try:
        with open(f"/proc/{pid}/stat", "rb") as f:
            rest = f.read().rsplit(b")", 1)[1].split()
        tck = os.sysconf("SC_CLK_TCK")
        return (int(rest[11]) + int(rest[12])) / tck, int(rest[21]) * os.sysconf("SC_PAGE_SIZE")
    except (OSError, IndexError, ValueError):
        return None


def dig(obj, path: str):
    """``a.b.0.c`` in nested dicts/lists, or None."""
    for part in path.split("."):
        if isinstance(obj, dict) and part in obj:
            obj = obj[part]
        elif isinstance(obj, list) and part.isdigit() and int(part) < len(obj):
            obj = obj[int(part)]
        else:
            return None
    return obj


def map_record(rec, mapping: dict | None) -> dict | None:
    """An external progress record -> a nodus progress event. *mapping*: {nodus field: dotted path
    in the record}; without one the record must use nodus' own field names. ``percent`` (0..100) is
    turned into ``progress`` (0..1)."""
    if not isinstance(rec, dict):
        return None
    mapping = mapping or {k: k for k in PROGRESS_FIELDS}
    ev: dict = {}
    for field, path in mapping.items():
        v = dig(rec, path)
        if v is None or isinstance(v, bool):
            continue
        if field in ("progress", "percent", "done", "total"):
            try:
                v = float(v)
            except (TypeError, ValueError):
                continue
        elif field in ("step", "message"):
            v = str(v)[:200]
        elif field == "steps" and not isinstance(v, list):
            continue
        ev[field] = v
    if "percent" in ev:
        ev["progress"] = ev.pop("percent") / 100
    return ev or None


class _Emitter:
    NUMBERS = ("progress", "done", "total", "percent", "weight")

    def __init__(self, out: str, numbers_only: bool = False):
        self.out, self.last, self.numbers_only = out, None, numbers_only

    def emit(self, ev: dict | None) -> None:
        if ev and self.numbers_only:  # blind observation: no step names or messages, which can carry results
            ev = {k: v for k, v in ev.items() if k in self.NUMBERS and isinstance(v, (int, float))}
        if not ev or ev == self.last:
            return
        self.last = ev
        line = json.dumps(dict(ev, t=round(time.time(), 3)), sort_keys=True) + "\n"
        try:
            fd = os.open(self.out, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
            try:
                os.write(fd, line.encode())
            finally:
                os.close(fd)
        except OSError:
            pass


class _Tail:
    """New bytes of a file, robust to truncation and replacement (rotation, atomic rewrite)."""

    def __init__(self, path: str, from_end: bool):
        self.path, self.off, self.ino = path, 0, None
        if from_end:
            try:
                st = os.stat(path)
                self.off, self.ino = max(0, st.st_size - 65536), st.st_ino
            except OSError:
                pass

    def read(self, limit: int = 1 << 20) -> str:
        try:
            st = os.stat(self.path)
            if (self.ino is not None and st.st_ino != self.ino) or st.st_size < self.off:
                self.off = 0
            self.ino = st.st_ino
            if st.st_size <= self.off:
                return ""
            with open(self.path, "rb") as f:
                if st.st_size - self.off > limit:  # far behind: only the recent part matters
                    self.off = st.st_size - min(limit, 65536)
                f.seek(self.off)
                data = f.read(st.st_size - self.off)
        except OSError:
            return ""
        self.off += len(data)
        return data.decode(errors="replace")


class ProgressSource:
    """Progress the observed process already produces, read without changing it:

    * ``tqdm`` / ``regex``: progress printed in its log (the last match counts);
    * ``json``: a snapshot file it rewrites (atomically or not: unparsable reads are skipped);
    * ``jsonl``: an append-only file of events, every line mapped.
    """

    def __init__(self, cfg: dict, logs: list[str], out: str, numbers_only: bool = False):
        import re

        self.kind = cfg.get("kind")
        self.mapping = cfg.get("map")
        self.emitter = _Emitter(out, numbers_only)
        self.partial = ""
        if self.kind in ("tqdm", "regex"):
            self.rx = re.compile(_TQDM if self.kind == "tqdm" else cfg["regex"])
            self.tails = [_Tail(p, from_end=True) for p in logs]
        elif self.kind == "jsonl":
            self.tails = [_Tail(cfg["path"], from_end=False)]
        elif self.kind == "json":
            self.path, self.sig = cfg["path"], None
        else:
            raise ValueError(f"unknown progress source {self.kind!r}")

    def _from_match(self, m) -> dict | None:
        if self.kind == "tqdm":
            desc, pct, d, ds, t, ts = m.groups()
            ev = {"done": float(d) * _SCALE[ds], "total": float(t) * _SCALE[ts]}
            if not ev["total"]:
                ev = {"progress": int(pct) / 100}
            if desc and desc.strip():
                ev["message"] = desc.strip()[:200]
            return ev
        g = {k: v for k, v in m.groupdict().items() if v is not None}
        if not m.groupdict():
            vals = [x for x in m.groups() if x is not None]
            g = {"done": vals[0], "total": vals[1]} if len(vals) >= 2 else ({"percent": vals[0]} if vals else {})
        if "pct" in g:
            g["percent"] = g.pop("pct")
        if "frac" in g:
            g["progress"] = g.pop("frac")
        return map_record(g, None)

    def scan(self) -> None:
        if self.kind == "json":
            try:
                st = os.stat(self.path)
                sig = (st.st_ino, st.st_size, st.st_mtime_ns)
                if sig == self.sig:
                    return
                with open(self.path) as f:
                    rec = json.load(f)
                self.sig = sig
            except (OSError, ValueError):
                return  # absent or caught mid-write: next time
            self.emitter.emit(map_record(rec, self.mapping))
            return
        if self.kind == "jsonl":
            text = self.partial + self.tails[0].read()
            lines = text.split("\n")
            self.partial = lines.pop()[-65536:]
            for line in lines:
                try:
                    self.emitter.emit(map_record(json.loads(line), self.mapping))
                except ValueError:
                    continue
            return
        found = None
        for t in self.tails:
            text = t.read()
            for m in self.rx.finditer(text):  # a line still being rewritten (\r) counts too
                found = m
        if found is not None:
            self.emitter.emit(self._from_match(found))


_CHECKPOINT = {"checkpoint", "checkpointed", "preempted", "capped", "suspended", "paused", "stopped", "timeout",
               "timed_out", "walltime"}
_RETRY = {"retry", "retrying", "requeued", "requeue", "pending_retry"}


LATE_COMPLETION_S = 600.0  # a record written later than this after the process ended is another run's
CLOCK_SLACK_S = 2.0  # file times vs. the process's start (same host; NFS needs synchronized clocks)


def completion_record(cfg: dict | None, started_at: float, attempt_id: str | None = None,
                      ended_at: float | None = None) -> dict | None:
    """Read the owning system's completion record (JSON) for this attempt. Its outcome is one of
    ``completed`` (exit code 0 or a success status), ``failed``, ``checkpoint`` (stopped to be
    resumed), ``retry`` (its owner will run it again), or None when the record says nothing usable.

    Whose record it is: with an ``attempt_id`` mapping, the id in the record decides, whatever the
    file times (``freshness``: ``attempt id``). Otherwise the file times do: a record older than
    the process is an earlier run's, and, once the process has ended (*ended_at*), one written
    more than LATE_COMPLETION_S after the end is taken to be a later run's."""
    if not cfg:
        return None
    path, mapping = cfg["path"], cfg.get("map") or {}
    out: dict = {"path": path, "outcome": None}
    try:
        st = os.stat(path)
    except OSError:
        out["why"] = "not found"
        return out
    try:
        with open(path) as f:
            rec = json.load(f)
    except (OSError, ValueError):
        out["why"] = "not readable JSON"
        return out
    if not isinstance(rec, dict):
        out["why"] = "not a JSON object"
        return out
    if attempt_id is not None and "attempt_id" in mapping:
        got = dig(rec, mapping["attempt_id"])
        if str(got) != str(attempt_id):
            out["why"] = f"it is for attempt {got!r}, not {attempt_id!r}"
            return out
        out["freshness"] = "attempt id"
    else:
        if st.st_mtime < started_at - CLOCK_SLACK_S:
            out["why"] = "older than the process (left by an earlier run)"
            return out
        late = st.st_mtime - ended_at if ended_at is not None else 0.0
        if late > LATE_COMPLETION_S:
            out["why"] = (f"written {late:.0f} s after the process ended, later than the {LATE_COMPLETION_S:.0f} s "
                          "accepted: taken to be another run's (an attempt_id mapping identifies records exactly)")
            return out
        out["freshness"] = "file time"
        if late > CLOCK_SLACK_S:
            out["late_s"] = round(late, 1)
    code = dig(rec, mapping["exit_code"]) if "exit_code" in mapping else next(
        (rec.get(k) for k in ("exit_code", "returncode", "exitcode", "rc") if k in rec), None)
    status = dig(rec, mapping.get("status", "status"))
    out.update(exit_code=code if isinstance(code, int) and not isinstance(code, bool) else None,
               status=str(status) if status is not None else None)
    word = (out["status"] or "").strip().lower()
    if word in _CHECKPOINT:
        out["outcome"] = "checkpoint"
    elif word in _RETRY:
        out["outcome"] = "retry"
    elif word in _OK:
        out["outcome"] = "completed"
    elif word in _BAD:
        out["outcome"] = "failed"
    elif out["exit_code"] is not None:
        out["outcome"] = "completed" if out["exit_code"] == 0 else "failed"
    else:
        out["why"] = "no exit code or known status in it"
    return out


def event_id(key: str) -> str:
    import hashlib

    return hashlib.sha256(key.encode()).hexdigest()[:20]


def emit_event(home: str, key: str, record: dict) -> str | None:
    """Append a local notification once per *key*, if notifications are enabled for the store.
    The id is derived from the key, and the file is created exclusively, so any number of
    writers, retries and restarts produce one event. Returns the id when it was written now."""
    cfg = read_json(os.path.join(home, "notify.json")) or {}
    if not cfg.get("enabled") or os.environ.get("NODUS_READ_ONLY") or os.environ.get("NODUS_PROGRESS_ONLY"):
        return None
    blind = record.get("project") in (cfg.get("blinded_projects") or [])
    if blind:  # neutral facts only
        record = {k: record[k] for k in ("kind", "opaque", "t", "project") if k in record}
        record["kind"] = "activity.ended" if record.get("kind", "").endswith("ended") else None
        if not record["kind"]:
            return None
    # unique across stores, and not reversible to a job number (the key space is small)
    eid = event_id(f"{(read_json(os.path.join(home, 'store.json')) or {}).get('store_id', '')}:{key}")
    d = os.path.join(home, "events")
    try:
        os.makedirs(d, mode=0o700, exist_ok=True)
        fd = os.open(os.path.join(d, eid + ".json"), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    except FileExistsError:
        return None
    except OSError:
        return None
    try:
        os.write(fd, (json.dumps(dict(record, id=eid, t=record.get("t") or round(time.time(), 3),
                                      **({} if blind else {"key": key})),
                                 sort_keys=True) + "\n").encode())
        os.fsync(fd)
    finally:
        os.close(fd)
    return eid


class Watcher:
    """Watch mode: observe a process nodus did not start, until it ends, and record what is known.

    Strictly passive: no signal, no change of priority, affinity, limits or environment, for the
    process or its descendants, and no admission tick when it ends (observation never starts
    anything). Its outcome comes only from the owning system's completion record; a process that
    just disappears only ends the observation.
    """

    SAMPLE_EVERY = 2.0

    def __init__(self, adir: str, launch: dict):
        self.adir, self.launch = adir, launch
        a = launch["adopt"]
        self.a = a
        if isinstance(a.get("sample_every"), (int, float)) and a["sample_every"] >= 1:  # adopt --sample-every
            self.SAMPLE_EVERY = float(a["sample_every"])
        self.pid, self.start = int(a["pid"]), a.get("starttime")
        self.me = os.getpid()
        self.stop_req: str | None = None
        self.seen_cpu: dict[str, float] = {}  # "pid:start" -> last own cpu seconds sampled
        self.rss, self.max_rss, self.last_sample, self.samples = 0, 0, 0.0, 0
        self.excluded: set[str] = set()
        self._roots_key, self._roots = None, set()  # observed.json, re-read only when it changes
        self._walk = children(self.me) is not None  # walk the tree, not all of /proc
        # adir = <home>/jobs/<id>/attempts/<n>
        self.home = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(adir))))
        self.job_id = int(os.path.basename(os.path.dirname(os.path.dirname(adir))))
        self.attempt = int(os.path.basename(adir))

    def _on_stop(self, signum, frame) -> None:
        self.stop_req = signal.Signals(signum).name

    def _alive(self) -> bool:
        return is_alive(self.pid, self.start)

    def _other_roots(self) -> set[tuple[int, int]]:
        """Processes other observations watch: their subtrees are theirs, not counted here."""
        path = os.path.join(self.home, "observed.json")
        try:
            s = os.stat(path)
            key = (s.st_ino, s.st_mtime_ns, s.st_size)
        except OSError:
            key = None
        if key is not None and key == self._roots_key:
            return self._roots
        self._roots_key = key
        roots = read_json(path) or {}
        mine = f"{self.pid}:{self.start}"
        out = set()
        for key in roots:
            if key != mine:
                p, _, st = key.partition(":")
                try:
                    out.add((int(p), int(st)))
                except ValueError:
                    pass
        self._roots = out
        return out

    def _tree(self) -> list[tuple[int, int]]:
        """The observed process and its live descendants, minus subtrees other observations own."""
        others = self._other_roots()
        if self._walk:
            out = self._walk_tree(others)
            if out is not None:
                return out
            self._walk = False  # this kernel has no children files after all: scan /proc
        kids: dict[int, list[tuple[int, int]]] = {}
        for name in os.listdir("/proc"):
            if name.isdigit():
                st = proc_stat(int(name))
                if st is not None and st[4] not in ("Z", "X"):
                    kids.setdefault(st[0], []).append((int(name), st[3]))
        out, stack = [], [(self.pid, self.start)]
        while stack:
            pid, st = stack.pop()
            out.append((pid, st))
            for c in kids.get(pid, ()):
                if c in others:  # another observation owns this subtree, its whole lifetime included
                    self.excluded.add(f"{c[0]}:{c[1]}")
                    sub = [c]
                    while sub:
                        x = sub.pop()
                        self.seen_cpu.pop(f"{x[0]}:{x[1]}", None)
                        sub.extend(kids.get(x[0], ()))
                    continue
                stack.append(c)
        return out

    def _walk_tree(self, others) -> list[tuple[int, int]] | None:
        """``_tree`` by following children files from the observed process (None: unsupported)."""
        out, stack = [], [(self.pid, self.start)]
        while stack:
            pid, st = stack.pop()
            out.append((pid, st))
            kids = children(pid)
            if kids is None:
                return None
            for k in kids:
                ks = proc_stat(k)
                if ks is None or ks[4] in ("Z", "X") or ks[0] != pid:
                    continue
                c = (k, ks[3])
                if c in others:  # another observation owns this subtree, its whole lifetime included
                    self.excluded.add(f"{k}:{ks[3]}")
                    sub = [k]
                    while sub:
                        x = sub.pop()
                        xs = proc_stat(x)
                        if xs is not None:
                            self.seen_cpu.pop(f"{x}:{xs[3]}", None)
                        sub.extend(children(x) or ())
                    continue
                stack.append(c)
        return out

    def _sample(self, force: bool = False) -> None:
        now = time.monotonic()
        if not force and now - self.last_sample < self.SAMPLE_EVERY:
            return
        self.last_sample = now
        if not self._alive():
            return
        rss = 0
        for pid, st in self._tree():  # read only
            r = _cpu_rss(pid)
            if r and starttime(pid) == st:
                self.seen_cpu[f"{pid}:{st}"] = max(self.seen_cpu.get(f"{pid}:{st}", 0.0), r[0])
                rss += r[1]
        self.samples += 1
        self.rss, self.max_rss = rss, max(self.max_rss, rss)
        self._write_usage(final=False)  # a snapshot for readers: atomic, but not flushed to disk

    def usage(self) -> dict:
        ok = bool(self.samples)
        return {"cpu_s": round(sum(self.seen_cpu.values()), 3) if ok else None, "rss_bytes": self.rss if ok else None,
                "max_rss_kb": self.max_rss // 1024 if ok else None, "processes_seen": len(self.seen_cpu),
                "samples": self.samples, "interval_s": self.SAMPLE_EVERY,
                "accounting": "unavailable" if not self.samples else "partial",
                "why": "sampled from /proc: processes shorter than the interval and CPU after the last sample "
                       "are missed" if self.samples else "the process could not be sampled",
                "excluded_observed": sorted(self.excluded)}

    def _write_usage(self, final: bool) -> None:
        try:
            write_json_atomic(os.path.join(self.adir, "usage.json"),
                              dict(self.usage(), sampled_at=round(time.time(), 3), final=final), durable=final)
        except OSError:
            pass

    def run(self) -> int:
        for s in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
            signal.signal(s, self._on_stop)
        a = self.a
        started_at = a.get("started_at") or time.time()
        log = os.path.join(self.adir, self.launch.get("log", "output.log"))
        if not os.path.lexists(log):
            if a.get("no_log"):  # adopted with --no-log: no path, no link, nothing of its output
                _append(log, "nodus: the output of this observed process is not recorded (adopted with --no-log)\n")
            elif a.get("log"):
                try:
                    os.symlink(a["log"], log)
                except OSError:
                    pass
            else:
                _append(log, f"nodus: observed process {self.pid}; its output goes to "
                             f"{a.get('output') or 'somewhere nodus cannot read'}, not to a file nodus can show\n")
        same_boot = not a.get("boot_id") or a["boot_id"] == boot_id()
        seen = same_boot and self._alive()
        st = proc_stat(self.pid) if seen else None
        write_json_atomic(os.path.join(self.adir, "shim.json"), {
            "schema": SCHEMA, "boot_id": boot_id(), "hostname": socket.gethostname(), "adopted": True,
            "observed": True, "shim": {"pid": self.me, "starttime": starttime(self.me)},
            "job": {"pid": self.pid, "starttime": self.start, "pgid": st[1] if st else None,
                    "ppid": st[0] if st else a.get("ppid")},
            "cgroup": None, "subreaper": False, "started_at": started_at,
        })
        source = None
        if a.get("progress") and not (a.get("no_log") and a["progress"].get("kind") in ("tqdm", "regex")):
            try:
                source = ProgressSource(a["progress"], a.get("logs") or [], os.path.join(self.adir, "progress.jsonl"),
                                        numbers_only=bool(a.get("blind")))
            except Exception:  # noqa: BLE001 - a bad source must not stop the watching
                source = None

        import select

        poller, pidfd = None, None
        if seen and hasattr(os, "pidfd_open"):
            try:
                pidfd = os.pidfd_open(self.pid)  # a read-only handle: it can only tell us it ended
                if starttime(self.pid) != self.start:  # the PID was reused in between
                    os.close(pidfd)
                    pidfd, seen = None, False
                else:
                    poller = select.poll()
                    poller.register(pidfd, select.POLLIN)
            except OSError:
                pidfd = None
        if seen:
            self._sample(force=True)
        while seen:
            if self.stop_req:
                self._write_usage(final=False)
                return 0  # stop watching; the process is not touched, and no outcome is recorded
            if pidfd is None and not self._alive():
                break
            self._sample()
            if source:
                source.scan()
            if poller is not None:
                # wake for the next sample, or twice a second to follow a progress source
                wait = 0.5 if source else max(0.05, self.SAMPLE_EVERY - (time.monotonic() - self.last_sample))
                if poller.poll(int(wait * 1000)):
                    break
            else:
                time.sleep(0.5)
        ended_at = time.time()
        if pidfd is not None:
            os.close(pidfd)
        if source:
            source.scan()
        time.sleep(0.5)  # let a completion record written at exit land
        comp = completion_record(a.get("completion"), started_at, a.get("external_attempt"), ended_at)
        usage = self.usage()
        self._write_usage(final=True)
        write_json_atomic(os.path.join(self.adir, "exit.json"), {
            "schema": SCHEMA, "status": "observed_ended", "adopted": True, "observed": True,
            "exit_code": None, "signal": None, "termination": "exit", "seen_alive": seen,
            "same_boot": same_boot, "started_at": started_at, "ended_at": ended_at,
            "wall_s": round(ended_at - started_at, 6), "observed_usage": usage, "completion": comp,
        })
        base = {"job": self.job_id, "attempt": self.attempt, "project": a.get("project"),
                "opaque": a.get("opaque"), "t": round(ended_at, 3)}
        emit_event(self.home, f"obs:{self.job_id}:{self.attempt}:ended",
                   dict(base, kind="observation.ended", pid=self.pid))
        if comp and comp.get("outcome"):
            emit_event(self.home, f"job:{self.job_id}:{self.attempt}:{comp['outcome']}",
                       dict(base, kind=f"job.{comp['outcome']}",
                            **({} if a.get("blind") else {"evidence": comp.get("path")})))
        return 0  # no admission tick: observation never starts other work


def _decode(status: int):
    if os.WIFEXITED(status):
        return os.WEXITSTATUS(status), None
    if os.WIFSIGNALED(status):
        return None, os.WTERMSIG(status)
    return None, None


def _unlink(path: str) -> None:
    try:
        os.unlink(path)
    except OSError:
        pass


def _append(path: str, text: str) -> None:
    try:
        with open(path, "a") as f:
            f.write(text)
    except OSError:
        pass


def main(argv: list[str]) -> int:
    if len(argv) != 2:
        print("usage: _shim.py <attempt_dir>", file=sys.stderr)
        return 2
    adir = argv[1]
    with open(os.path.join(adir, "launch.json")) as f:
        launch = json.load(f)
    if launch.get("adopt"):
        return Watcher(adir, launch).run()
    return Shim(adir).run()


if __name__ == "__main__":
    sys.exit(main(sys.argv))
