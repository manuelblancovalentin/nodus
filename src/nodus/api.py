"""Operations shared by the CLI and the Python API."""

from __future__ import annotations

import os
import signal
import subprocess
import time

from . import _shim as proc
from . import launch as L
from . import states as S
from .store import Store
from .util import read_json


def _store(store) -> Store:
    return store if isinstance(store, Store) else Store(store)


# --------------------------------------------------------------------------- submit


def submit(cmd, *, store=None, **kw) -> int:
    """Submit a command (list = argv, str = shell). Keyword args as in the CLI:
    project, name, tags, when (list of condition strings), after (list of (func, id)),
    time_limit, grace, tier, allow_daemons, cwd, env, shell."""
    from .jobspec import submit_command

    when = kw.pop("when", ())
    if isinstance(when, str):
        when = [when]
    after = [("ok", str(a)) for a in kw.pop("after", ())]
    return submit_command(_store(store), cmd, when=when, after=after, **kw)


def submit_flow(text: str, *, store=None, **kw) -> int:
    from .jobspec import submit_flow as _sf

    return _sf(_store(store), text, **kw)


def status(job_id: int, store=None) -> dict:
    st = _store(store)
    return st.refresh(job_id)


# --------------------------------------------------------------------------- wait


def exit_code_for(st: dict) -> int:
    state = st["state"]
    if state == S.SUCCEEDED:
        return 0 if st.get("kind") == "flow" else (st.get("exit_code") or 0)
    if state == S.FAILED:
        if st.get("exit_code") not in (None, 0):
            return st["exit_code"]
        if st.get("signal"):
            return 128 + signal.Signals[st["signal"]].value
        return 1
    if st.get("termination") == "stopped_by_policy":
        return S.EXIT_CODES["stopped_by_policy"]
    return S.EXIT_CODES.get(state, 1)


def wait(job_ids, store=None, timeout: float | None = None, poll: float = 0.5, on_change=None) -> dict[int, dict]:
    """Block until every job is terminal (or ``unknown``). Returns {id: status}."""
    from .scheduler import tick

    st = _store(store)
    deadline = None if timeout is None else time.monotonic() + timeout
    last_tick = 0.0
    seen: dict[int, str] = {}
    while True:
        now = time.monotonic()
        if now - last_tick > 5:  # safety net: make sure admission keeps moving
            tick(st)
            last_tick = now
        res = {}
        for j in job_ids:
            spec = st.spec(j)
            if spec.get("kind") == "flow":
                for k in st.children(j):
                    st.refresh(k)
            res[j] = st.refresh(j, spec)
            if on_change and seen.get(j) != res[j]["state"]:
                on_change(j, res[j])
            seen[j] = res[j]["state"]
        if all(r["state"] in S.TERMINAL or r["state"] == S.UNKNOWN for r in res.values()):
            return res
        if deadline is not None and time.monotonic() >= deadline:
            raise TimeoutError("timed out waiting for jobs")
        time.sleep(poll)


# --------------------------------------------------------------------------- cancel


def _systemctl(*args: str) -> subprocess.CompletedProcess:
    env = dict(os.environ)
    env.setdefault("XDG_RUNTIME_DIR", L.runtime_dir())
    return subprocess.run(["systemctl", "--user", *args], capture_output=True, text=True, timeout=30, env=env)


def _cgroup_populated(path: str | None) -> bool:
    if not path:
        return False
    try:
        with open(f"/sys/fs/cgroup{path}/cgroup.procs") as f:
            return bool(f.read().strip())
    except OSError:
        return False


def _kill_unsupervised(adir: str, intent: dict, shim: dict | None, grace: float) -> str:
    """Stop a job whose supervisor is gone. Only the job's own cgroup or verified processes."""
    grace = min(grace, 10.0)
    if intent.get("tier") == "systemd" and intent.get("unit"):
        unit = intent["unit"]
        _systemctl("kill", "--kill-whom=all", "--signal=SIGTERM", unit)
        cg = (shim or {}).get("cgroup")
        end = time.monotonic() + grace
        while time.monotonic() < end and _cgroup_populated(cg):
            time.sleep(0.2)
        _systemctl("kill", "--kill-whom=all", "--signal=SIGKILL", unit)
        return f"killed every process in unit {unit}"
    if not shim:
        return "nothing to kill: no supervisor record"
    job = shim["job"]
    sid, t0 = job["pid"], job.get("starttime") or 0

    def members():
        out = []
        for name in os.listdir("/proc"):
            if name.isdigit():
                stt = proc.proc_stat(int(name))
                # same session as the job and started no earlier than it: the job's own tree
                if stt and stt[2] == sid and stt[3] >= t0 and stt[4] not in ("Z", "X"):
                    out.append((int(name), stt[3]))
        return out

    for sig in (signal.SIGTERM, signal.SIGKILL):
        for pid, start in members():
            proc.signal_verified(pid, start, sig)
        end = time.monotonic() + (grace if sig == signal.SIGTERM else 2)
        while time.monotonic() < end and members():
            time.sleep(0.1)
    return "signalled the job's session (descendants that left the session cannot be found in this tier)"


def cancel(job_ids, store=None) -> list[tuple[int, str]]:
    st = _store(store)
    out = []
    for jid in job_ids:
        spec = st.spec(jid)
        if spec.get("kind") == "flow":
            st.add_event(jid, "cancel_requested")
            kids = st.children(jid)
            res = cancel(kids, st)
            n = sum(1 for _, msg in res if not msg.startswith("already"))
            st.refresh(jid, spec)
            out.append((jid, f"cancelling flow: {n} of {len(kids)} tasks affected"))
            continue
        cur = st.refresh(jid, spec)
        state = cur["state"]
        if state == S.WAITING:
            st.add_event(jid, "cancelled", reason="cancelled by user before launch")
            st.refresh(jid, spec)
            out.append((jid, "cancelled (was waiting)"))
            continue
        if state not in S.LAUNCHED:
            out.append((jid, f"already {state}"))
            continue
        n = cur["attempt"]
        adir = st.attempt_dir(jid, n)
        st.add_event(jid, "cancel_requested", attempt=n)
        intent = read_json(os.path.join(adir, "intent.json")) or {}
        shim = read_json(os.path.join(adir, "shim.json"))
        if state == S.RUNNING_UNSUPERVISED:
            msg = _kill_unsupervised(adir, intent, shim, float(spec.get("grace", 30)))
        elif intent.get("tier") == "systemd":
            r = _systemctl("stop", "--no-block", intent["unit"])
            msg = "stop requested" if r.returncode == 0 else f"systemctl stop failed: {r.stderr.strip()}"
        else:
            target = (shim or {}).get("shim") or {}
            if not target:
                la = read_json(os.path.join(adir, "launcher.json")) or {}
                target = {"pid": la.get("shim_pid"), "starttime": la.get("shim_starttime")}
            ok = target.get("pid") and proc.signal_verified(target["pid"], target.get("starttime"), signal.SIGTERM)
            msg = "stop requested" if ok else "supervisor not found (it may have just exited)"
        st.refresh(jid, spec)
        out.append((jid, msg))
    return out


# --------------------------------------------------------------------------- rerun / resolve


def rerun(job_id: int, store=None, env: dict | None = None) -> int:
    """New attempt of the same job spec (lineage is kept: attempts are numbered)."""
    from .scheduler import tick

    st = _store(store)
    spec = st.spec(job_id)
    if spec.get("kind") == "flow":
        raise ValueError("rerun a flow's tasks individually (flow rerun comes later)")
    with st.lock():
        cur = st.refresh(job_id, spec)
        if cur["state"] in S.ACTIVE:
            raise ValueError(f"job {job_id} is {cur['state']}; cancel it first")
        alloc = None
        if spec.get("needs"):  # resources are hard constraints: allocate now or refuse
            from . import registry as R
            from . import windows as W

            cfgs = R.load(st)
            used, held = R.usage(st)
            for name, k in spec["needs"].items():
                if name not in cfgs:
                    raise ValueError(f"resource {name!r} no longer exists")
                if used.get(name, 0) + k > cfgs[name]["capacity"]:
                    raise ValueError(f"{name}: {cfgs[name]['capacity'] - used.get(name, 0)} of "
                                     f"{cfgs[name]['capacity']} free, needs {k}; try again later")
                if not W.state(W.parse_all(cfgs[name].get("windows")), time.time())[0]:
                    raise ValueError(f"{name}: its window is closed")
            alloc = R.allocate(cfgs, spec["needs"], held)
        n = L.launch(st, job_id, spec, env=dict(os.environ) if env is None else env, alloc=alloc)
        st.add_event(job_id, "rerun", attempt=n)
        st.refresh(job_id, spec)
    tick(st)
    return n


def resolve(job_id: int, as_state: str, note: str = "", store=None) -> dict:
    st = _store(store)
    cur = st.refresh(job_id)
    recorded = cur.get("recorded_state", cur["state"])
    if recorded not in S.RESOLVABLE:
        raise ValueError(f"job {job_id} is {recorded}; only {', '.join(sorted(S.RESOLVABLE))} can be resolved")
    if as_state not in S.RESOLVE_TARGETS:
        raise ValueError(f"--as must be one of {', '.join(sorted(S.RESOLVE_TARGETS))}")
    st.add_event(job_id, "resolved", attempt=cur["attempt"], **{"as": as_state}, note=note)
    return st.refresh(job_id)


def archive(job_ids, store=None, undo: bool = False) -> list[tuple[int, str]]:
    """Hide finished jobs (and flows with all their tasks) from ls/watch. Files are kept."""
    st = _store(store)
    out = []
    for jid in job_ids:
        cur = st.refresh(jid)
        if not undo and cur["state"] not in S.TERMINAL:
            out.append((jid, f"not archived: still {cur['state']}"))
            continue
        st.add_event(jid, "unarchived" if undo else "archived")
        st.refresh(jid)
        out.append((jid, "unarchived" if undo else "archived"))
    return out


def set_priority(job_ids, priority: int, store=None) -> list[tuple[int, str]]:
    """Change the priority of waiting jobs (a flow: its waiting tasks). Takes effect at the next
    admission; running jobs are never affected."""
    from .jobspec import check_int
    from .scheduler import tick

    priority = check_int(priority, "priority")
    st = _store(store)
    out = []
    for jid in job_ids:
        targets = st.children(jid) if st.spec(jid).get("kind") == "flow" else [jid]
        n = 0
        for t in targets:
            if st.refresh(t)["state"] == S.WAITING:
                st.add_event(t, "priority", value=priority)
                st.refresh(t)
                n += 1
        if st.spec(jid).get("kind") == "flow":
            out.append((jid, f"priority {priority} for {n} waiting task(s)"))
        else:
            out.append((jid, f"priority {priority}" if n else f"not changed: {st.refresh(jid)['state']}"))
    tick(st)
    return out
