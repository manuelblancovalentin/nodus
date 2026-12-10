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


def write_json_atomic(path: str, obj: dict, mode: int = 0o644) -> None:
    tmp = f"{path}.tmp.{os.getpid()}"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, mode)
    try:
        os.write(fd, (json.dumps(obj, indent=1, sort_keys=True) + "\n").encode())
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(tmp, path)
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
            )
        except OSError as e:
            os.close(log_fd)
            _unlink(env_path)
            msg = f"nodus: cannot execute {self.launch['argv'][0]!r}: {e.strerror}\n"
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

        if self.launch.get("time_limit"):
            self.deadlines["time_limit"] = t0 + float(self.launch["time_limit"])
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
        wall = (ended_main if main_status is not None else time.monotonic()) - t0
        ru_c = resource.getrusage(resource.RUSAGE_CHILDREN)
        ru_s = resource.getrusage(resource.RUSAGE_SELF)
        code, sig = _decode(main_status) if main_status is not None else (None, None)
        cg = read_cgroup_stats(own_cgroup()) if self.launch.get("tier") == "systemd" else None
        if cg is not None:
            cg["shim_cpu_s"] = ru_s.ru_utime + ru_s.ru_stime
            if "usage_usec" in cg:
                cg["job_cpu_s"] = max(0.0, cg["usage_usec"] / 1e6 - cg["shim_cpu_s"])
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
        """Start the admission tick (detached) so dependents of this job can start."""
        cmd = self.launch.get("on_exit")
        if not cmd:
            return
        try:
            subprocess.Popen(cmd, cwd="/", start_new_session=True, stdin=subprocess.DEVNULL,
                             stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, close_fds=True)
        except OSError:
            pass  # every nodus command also ticks; this is only the fast path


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
    return Shim(argv[1]).run()


if __name__ == "__main__":
    sys.exit(main(sys.argv))
