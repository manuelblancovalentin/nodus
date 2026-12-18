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


def wait(job_ids, store=None, timeout: float | None = None, poll: float = 0.5, on_change=None,
         first: bool = False) -> dict[int, dict]:
    """Block until every job is terminal (or ``unknown``), or with *first* until any one is.
    Returns {id: status}."""
    from .scheduler import refresh_or_tick

    st = _store(store)
    deadline = None if timeout is None else time.monotonic() + timeout
    last_tick = 0.0
    seen: dict[int, str] = {}
    while True:
        now = time.monotonic()
        if now - last_tick > 5:  # safety net: make sure admission keeps moving (not in read-only mode)
            refresh_or_tick(st)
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
        done = [r["state"] in S.TERMINAL or r["state"] == S.UNKNOWN for r in res.values()]
        if all(done) or (first and any(done)):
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
    if shim and shim.get("observed"):  # never: an observed process is not nodus' to stop
        return "not signalled: an observed process"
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
    from . import policy

    policy.guard("cancel")
    st = _store(store)
    out = []
    for jid in job_ids:
        spec = st.spec(jid)
        if spec.get("observed"):  # every caller (CLI, panel, bulk, project-wide) ends up here
            out.append((jid, "not cancelled: an observed process belongs to whoever started it; nodus never "
                             "signals it (`nodus unobserve` stops watching it)"))
            continue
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
        if state == S.WAITING and cur.get("rerun"):  # withdraw the request; earlier attempts stay as they were
            st.add_event(jid, "rerun_withdrawn", reason="rerun cancelled by user before launch")
            try:
                os.unlink(os.path.join(st.job_dir(jid), "env.json"))
            except FileNotFoundError:
                pass
            out.append((jid, f"rerun withdrawn (now {st.refresh(jid, spec)['state']} again)"))
            continue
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


def rerun(job_id: int, store=None, env: dict | None = None, ignore_condition: bool = False) -> dict:
    """Request a new attempt of a finished job. Returns its status (``waiting``, or already launched).

    The request goes through admission like a new job: slot pools, flow ``max_parallel``, named
    resources, priority, and the job's own condition. Rules:

    * ``unknown`` is refused: nodus cannot tell whether the last attempt still runs, so a rerun could
      run it twice. Find out, record it with ``resolve`` (auditable), then rerun.
    * active jobs (waiting, running...) are refused: cancel first.
    * the condition is evaluated now. If it can no longer hold (a dependency failed, a ``before()``
      passed, a branch not taken: typical of ``dependency_failed`` and ``skipped`` jobs), the rerun is
      refused with the explanation; rerun the dependency first, or pass *ignore_condition* to run it
      anyway (recorded). If it is undecided, the rerun waits for it like any job.
    * the attempt runs with *env* (default: the environment of whoever requests the rerun), not the
      original submission's, which is never kept once a job starts (it may hold secrets). How it
      differs from the submission (allow-listed values, variable names) is recorded and shown.
    """
    from . import conditions as C
    from . import policy
    from .provenance import ENV_ALLOW, requester
    from .scheduler import _lookup, tick
    from .util import write_json_atomic

    policy.guard("rerun")
    st = _store(store)
    spec = st.spec(job_id)
    if spec.get("observed"):
        raise ValueError(f"job {job_id} observes a process nodus did not start; nodus never runs or restarts it. "
                         f"To follow a resumed run: nodus adopt NEW_PID --job {job_id}")
    if spec.get("kind") == "flow":
        raise ValueError("rerun a flow's tasks individually (flow rerun comes later)")
    with st.lock():
        cur = st.refresh(job_id, spec)
        if cur["state"] == S.UNKNOWN:
            raise ValueError(
                f"job {job_id} is unknown: nodus cannot tell whether its last attempt is still running, so a "
                f"rerun could run it twice. Check (nodus show {job_id}), then record what happened with "
                f"`nodus resolve {job_id} --as failed --note '...'` (or succeeded), and rerun")
        if cur.get("rerun"):
            raise ValueError(f"job {job_id} already has a rerun waiting for admission")
        if cur["state"] in S.ACTIVE:
            raise ValueError(f"job {job_id} is {cur['state']}; cancel it first")
        cond = spec.get("when")
        if cond and not ignore_condition:
            node = C.parse(cond)
            lookup = _lookup(st)[0]
            if C.evaluate(node, lookup) is False:
                raise ValueError(
                    f"job {job_id}'s condition can no longer be met: {C.explain(node, lookup, label=st.label)}. "
                    "Rerun what it depends on first, or rerun with ignore_condition=True (--ignore-condition) "
                    "to run it regardless")
        if spec.get("needs"):  # resources: must still exist and be big enough; capacity is waited for
            from . import registry as R

            cfgs = R.load(st)
            for name, k in spec["needs"].items():
                if name not in cfgs:
                    raise ValueError(f"resource {name!r} no longer exists")
                if k > cfgs[name]["capacity"]:
                    raise ValueError(f"{name}: needs {k}, but it only has {cfgs[name]['capacity']}")
        env = dict(os.environ) if env is None else dict(env)
        sub = (spec.get("provenance") or {})
        orig_vals, orig_names = sub.get("env") or {}, set(sub.get("env_names") or []) | set(sub.get("env") or {})
        changed = {k: [orig_vals.get(k), env.get(k)] for k in ENV_ALLOW if orig_vals.get(k) != env.get(k)}
        atts = st.attempts(job_id)
        write_json_atomic(os.path.join(st.job_dir(job_id), "env.json"), env, mode=0o600)
        st.add_event(job_id, "rerun_requested", after_attempt=atts[-1] if atts else 0,
                     previous_state=cur["state"], ignore_condition=bool(ignore_condition),
                     env_source="rerun requester", requested_by=requester(),
                     env_changed=changed, env_names_added=sorted(set(env) - orig_names),
                     env_names_removed=sorted(orig_names - set(env)))
        st.refresh(job_id, spec)
    tick(st)
    return st.refresh(job_id)


def resolve(job_id: int, as_state: str, note: str = "", store=None) -> dict:
    from . import policy

    policy.guard("resolve")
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
    from . import policy

    policy.guard("archive")
    st = _store(store)
    out = []
    for jid in job_ids:
        cur = st.refresh(jid)
        settled = cur["state"] in S.TERMINAL or (cur["state"] == S.UNKNOWN and st.spec(jid).get("observed"))
        if not undo and not settled:
            out.append((jid, f"not archived: still {cur['state']}"))
            continue
        st.add_event(jid, "unarchived" if undo else "archived")
        st.refresh(jid)
        out.append((jid, "unarchived" if undo else "archived"))
    return out


def set_priority(job_ids, priority: int, store=None) -> list[tuple[int, str]]:
    """Change the priority of waiting jobs (a flow: its waiting tasks). Takes effect at the next
    admission; running jobs are never affected."""
    from . import policy
    from .jobspec import check_int
    from .scheduler import tick

    policy.guard("changing a priority")
    priority = check_int(priority, "priority")
    st = _store(store)
    out = []
    for jid in job_ids:
        if st.spec(jid).get("observed"):
            out.append((jid, "not changed: an observed job is never scheduled by nodus"))
            continue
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


def unobserve(job_ids, store=None) -> list[tuple[int, str]]:
    """Stop observing: stop the watcher of each observed job and record it. The process itself is
    never touched; the job keeps its history and ends ``unknown`` (unless it had already ended)."""
    from . import policy

    policy.guard("unobserve")
    st = _store(store)
    out = []
    for jid in job_ids:
        spec = st.spec(jid)
        if not spec.get("observed"):
            out.append((jid, "not an observed job (use cancel)"))
            continue
        cur = st.refresh(jid, spec)
        if cur["state"] not in S.LAUNCHED:
            out.append((jid, f"not being observed ({cur['state']})"))
            continue
        n = cur["attempt"]
        adir = st.attempt_dir(jid, n)
        st.add_event(jid, "unobserved", attempt=n)
        la = (read_json(os.path.join(adir, "launch.json")) or {}).get("adopt") or {}
        if la.get("pid"):
            from .adoption import _note_root

            with st.lock():
                _note_root(st, f"{la['pid']}:{la.get('starttime')}", add=False)
        intent = read_json(os.path.join(adir, "intent.json")) or {}
        shim = read_json(os.path.join(adir, "shim.json")) or {}
        if intent.get("tier") == "systemd" and intent.get("unit"):
            _systemctl("stop", "--no-block", intent["unit"])  # the watcher's unit; the process is not in it
        else:
            w = shim.get("shim") or {}
            if not w:
                la = read_json(os.path.join(adir, "launcher.json")) or {}
                w = {"pid": la.get("shim_pid"), "starttime": la.get("shim_starttime")}
            if w.get("pid"):
                proc.signal_verified(w["pid"], w.get("starttime"), signal.SIGTERM)  # nodus' own watcher only
        st.refresh(jid, spec)
        out.append((jid, "no longer observed (the process was not touched)"))
    return out


def observations(store=None, project: str | None = None, active: bool = False) -> list[dict]:
    """Observed jobs and what is known about each (see ``adoption.observation``). Read-only."""
    from .adoption import observations as _obs

    return _obs(_store(store), project=project, active=active)


def observation(job_id: int, store=None) -> dict:
    from .adoption import observation as _obs

    return _obs(_store(store), job_id)


def notifications(store=None, unacknowledged: bool = True) -> list[dict]:
    """Local notifications (oldest first). Read-only."""
    from . import events

    return events.list_events(_store(store).home, unacknowledged=unacknowledged)


def acknowledge(event_ids, store=None) -> list[tuple[str, str]]:
    from . import events, policy

    policy.guard("acknowledging notifications")
    return events.acknowledge(_store(store).home, event_ids)
