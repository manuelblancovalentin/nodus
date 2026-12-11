"""Evidence-based state of one attempt.

Inputs are the attempt's own records (``intent.json``, ``launcher.json``, ``shim.json``,
``exit.json``), the job's event log, and live OS evidence (/proc, cgroup, boot id). The output
is a state plus the evidence behind it. Nothing here ever signals or modifies a process.
"""

from __future__ import annotations

import os
import subprocess
import time
from dataclasses import dataclass, field

from . import _shim as proc
from . import states as S
from .util import fmt_duration, fmt_size, read_json


def _dur(s) -> str:
    return fmt_duration(s) if isinstance(s, (int, float)) else "?"


def _size(n) -> str:
    return fmt_size(n) if n is not None else "?"


def _oom_note(ex: dict) -> list[str]:
    n = (ex.get("limits") or {}).get("oom_kills") or (ex.get("cgroup") or {}).get("oom_kills")
    return [f"the kernel's OOM killer killed {n} process{'es' if n != 1 else ''} in its tree"] if n else []

START_GRACE_S = 30.0  # how long an attempt may stay without shim.json before we judge it


@dataclass
class Verdict:
    state: str
    evidence: list[str] = field(default_factory=list)
    termination: str | None = None
    exit: dict | None = None
    shim: dict | None = None


def _cgroup_populated(path: str | None) -> bool | None:
    if not path:
        return None
    try:
        with open(f"/sys/fs/cgroup{path}/cgroup.procs") as f:
            return bool(f.read().strip())
    except FileNotFoundError:
        return False  # the unit (and its cgroup) is gone
    except OSError:
        return None


def unit_active(unit: str) -> bool | None:
    """True/False if systemd answers, None if the user manager cannot be asked."""
    try:
        r = subprocess.run(
            ["systemctl", "--user", "show", unit, "-p", "ActiveState", "--value"],
            capture_output=True, text=True, timeout=5,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    if r.returncode != 0:
        return None
    return r.stdout.strip() in ("active", "activating", "deactivating", "reloading")


def from_exit(ex: dict, cancel_requested: bool) -> Verdict:
    v = _from_exit(ex, cancel_requested)
    if ex.get("leftovers_killed"):
        v.evidence.append(f"{ex['leftovers_killed']} leftover process(es) killed after the job exited "
                          "(--allow-daemons keeps them)")
    return v


def _observed(ex: dict) -> Verdict:
    """An observation ended. Only the owning system's completion record establishes an outcome:
    completed -> succeeded, failed -> failed. A checkpoint stop or a pending retry is recorded as
    such (the work is not finished; a resumed run is a new attempt). Anything else, including a
    process that merely disappeared, only ends the observation: unknown."""
    if not ex.get("seen_alive", True):
        base = ("observation ended: the process was already gone when watching started"
                + ("" if ex.get("same_boot", True) else " (the host rebooted)"))
    else:
        base = "observation ended: the process is gone"
    comp = ex.get("completion") or {}
    how = (f"exit code {comp['exit_code']}" if comp.get("exit_code") is not None and not comp.get("status")
           else f"status {comp.get('status')!r}")
    out = comp.get("outcome")
    if out and comp.get("late_s"):
        base += f" (its owner's record was written {comp['late_s']:.0f} s later)"
    if out == "completed":
        return Verdict(S.SUCCEEDED, [f"{base}; its owner's completion record {comp['path']} says {how}"], "completed", ex)
    if out == "failed":
        return Verdict(S.FAILED, [f"{base}; its owner's completion record {comp['path']} says {how}"], "failed", ex)
    if out == "checkpoint":
        return Verdict(S.UNKNOWN, [f"{base}; its owner's record {comp['path']} says it stopped at a checkpoint "
                                   f"({how}): not finished", "a resumed run is the next attempt: "
                                   "nodus adopt NEW_PID --job JOB (or the same --external-id)"], "checkpoint", ex)
    if out == "retry":
        return Verdict(S.UNKNOWN, [f"{base}; its owner's record {comp['path']} says it will be retried ({how})",
                                   "the retry is the next attempt: nodus adopt NEW_PID --job JOB"], "retry", ex)
    ev = [f"{base}. Disappearing establishes only that observation ended, not how the work ended"]
    if comp:
        ev.append(f"completion record {comp.get('path')}: {comp.get('why') or 'no outcome'}")
    ev.append("record the outcome when known: nodus resolve JOB --as succeeded|failed --note '...'")
    return Verdict(S.UNKNOWN, ev, "observation_ended", ex)


def _from_exit(ex: dict, cancel_requested: bool) -> Verdict:
    if ex.get("observed") or ex.get("adopted"):
        return _observed(ex)
    term = ex.get("termination")
    code, sig = ex.get("exit_code"), ex.get("signal")
    outcome = f"exit code {code}" if sig is None else f"killed by {sig}"
    if ex.get("status") == "exec_failed":
        return Verdict(S.FAILED_TO_START, [f"exec failed: {ex.get('error')}"], "exec_failed", ex)
    if term == "time_limit":
        return Verdict(S.TIMED_OUT, [f"time limit reached; {outcome}"], "time_limit", ex)
    lim = ex.get("limits") or {}
    if term == "cpu_limit":
        used = f" ({_dur(lim['cpu_used_s'])} used)" if lim.get("cpu_used_s") is not None else ""
        return Verdict(S.TIMED_OUT, [f"CPU-time limit {_dur(lim.get('cpu_limit'))} reached{used}; {outcome}"],
                       "cpu_limit", ex)
    if term == "memory_limit":
        n = lim.get("oom_kills") or 0
        return Verdict(S.FAILED, [f"killed by the memory limit ({_size(lim.get('memory_max'))}; {n} OOM kill"
                                  f"{'s' if n != 1 else ''} in its tree); {outcome}"], "memory_limit", ex)
    if cancel_requested:
        return Verdict(S.CANCELLED, [f"cancelled by user; {outcome}"], "cancelled", ex)
    if term == "stop_signal":
        why = f"stopped from outside nodus ({ex.get('stop_signal')}); {outcome}"
        return Verdict(S.FAILED, [why], "stopped_externally", ex)
    if code == 0 and sig is None:
        return Verdict(S.SUCCEEDED, [outcome] + _oom_note(ex), "exit", ex)
    return Verdict(S.FAILED, [outcome] + _oom_note(ex), "exit", ex)


def attempt_state(adir: str, cancel_requested: bool = False, now: float | None = None) -> Verdict:
    now = time.time() if now is None else now
    ex = read_json(os.path.join(adir, "exit.json"))
    if ex is not None:
        return from_exit(ex, cancel_requested)

    intent = read_json(os.path.join(adir, "intent.json")) or {}
    shim = read_json(os.path.join(adir, "shim.json"))
    boot = proc.boot_id()
    tier = intent.get("tier")

    launch_err = read_json(os.path.join(adir, "launch_error.json"))
    if launch_err is not None:
        return Verdict(S.FAILED_TO_START, [f"launch failed: {launch_err.get('error')}"], "launch_failed")

    if shim is not None:
        if shim.get("boot_id") and boot and shim["boot_id"] != boot:
            if shim.get("observed"):  # its end was not seen: no outcome is established
                return Verdict(S.UNKNOWN, ["host rebooted while the process was observed; how it ended is unknown"],
                               "reboot", shim=shim)
            return Verdict(S.LOST, ["host rebooted since the attempt started (boot_id changed)"], "reboot", shim=shim)
        s = shim["shim"]
        if proc.is_alive(s["pid"], s.get("starttime")):
            st = S.STOPPING if cancel_requested else S.RUNNING
            return Verdict(st, [f"supervisor pid {s['pid']} alive"], shim=shim)
        # Supervisor is gone. It may have just written exit.json: look again.
        ex = read_json(os.path.join(adir, "exit.json"))
        if ex is not None:
            return from_exit(ex, cancel_requested)
        j = shim["job"]
        job_alive = proc.is_alive(j["pid"], j.get("starttime"))
        populated = _cgroup_populated(shim.get("cgroup")) if tier == "systemd" else None
        if job_alive or populated:
            ev = ["supervisor died without an exit record"]
            if shim.get("observed"):
                ev = ["not watched: the watcher stopped (the observed process was not touched)",
                      f"observed pid {j['pid']} still alive; `nodus adopt {j['pid']} --job JOB` watches it again"]
            ev.append(f"job pid {j['pid']} still alive" if job_alive else "job's cgroup still has processes")
            return Verdict(S.RUNNING_UNSUPERVISED, ev, shim=shim)
        if shim.get("observed"):
            return Verdict(S.UNKNOWN, ["the observed process ended while nobody watched it; its outcome is unknown"],
                           "unwatched", shim=shim)
        return Verdict(S.LOST, ["supervisor died without an exit record; job processes are gone"], "supervisor_died", shim=shim)

    # No shim.json yet: the attempt is starting, or failed before the shim could record itself.
    if intent.get("boot_id") and boot and intent["boot_id"] != boot:
        return Verdict(S.LOST, ["host rebooted before the attempt finished starting"], "reboot")
    age = now - float(intent.get("t", now))
    def gone(why: str) -> Verdict:
        # The supervisor ended before it could even record itself (so the job never ran).
        if cancel_requested:
            return Verdict(S.CANCELLED, ["cancelled before the job started"], "cancelled")
        return Verdict(S.FAILED_TO_START, [why], "launch_failed")

    if tier == "detached":
        launcher = read_json(os.path.join(adir, "launcher.json"))
        if launcher:
            if proc.is_alive(launcher["shim_pid"], launcher.get("shim_starttime")):
                return Verdict(S.STARTING, ["supervisor process alive, not yet recorded"])
            ex = read_json(os.path.join(adir, "exit.json"))  # it may have just finished
            if ex is not None:
                return from_exit(ex, cancel_requested)
            if read_json(os.path.join(adir, "shim.json")) is None:
                return gone("supervisor exited before starting the job")
            return attempt_state(adir, cancel_requested, now)
    elif tier == "systemd" and intent.get("unit"):
        active = unit_active(intent["unit"])
        if active is False and (cancel_requested or age > 2):
            if read_json(os.path.join(adir, "shim.json")) is None and read_json(os.path.join(adir, "exit.json")) is None:
                return gone(f"unit {intent['unit']} ended before the supervisor started the job")
            return attempt_state(adir, cancel_requested, now)
        if active:
            if age > START_GRACE_S:
                return Verdict(S.RUNNING_UNSUPERVISED, [f"unit {intent['unit']} active but supervisor never recorded itself"])
            return Verdict(S.STARTING, [f"unit {intent['unit']} active"])
        if active is None and age > START_GRACE_S:
            return Verdict(S.UNKNOWN, ["systemd user manager unreachable; cannot inspect the unit"])
    if age <= START_GRACE_S:
        return Verdict(S.STARTING, [f"launched {age:.1f}s ago"])
    return Verdict(S.FAILED_TO_START, [f"no supervisor record {age:.0f}s after launch"], "launch_failed")
