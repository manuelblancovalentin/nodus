"""Turning user input into job specs: single commands and flow files.

A **flow** is one job whose children are tasks with conditions between them. It is read from
stdin (``nodus submit < flow.toml``, ``generate.py | nodus submit``) in TOML or JSON::

    name = "sweep-v3"            # flow name (optional)
    project = "vision"            # optional; default: NODUS_PROJECT, git repo name, "default"
    max_parallel = 8             # at most 8 tasks of this flow running at once (optional)

    [defaults]                   # applied to every task (each task may override)
    cwd = "."                    # relative to the directory nodus submit runs in
    time_limit = "2h"
    tags = ["sweep"]

    [[task]]
    name = "prep"
    cmd = ["python", "prep.py"]  # a list runs directly; a string runs through /bin/sh -c

    [[task]]
    name = "train"
    cmd = "python train.py --lr {lr} --seed {seed}"
    matrix = { lr = [0.1, 0.01], seed = [1, 2] }   # 4 tasks: train[lr=0.1,seed=1], ...
    after = ["prep"]                               # shorthand for when = "ok(prep)"

    [[task]]
    name = "report"
    cmd = ["python", "report.py"]
    when = "done(train) && !failed(prep)"          # any condition; names may be groups

A name that expands to several tasks (a matrix) means all of them in conditions.
"""

from __future__ import annotations

import itertools
import json
import os
import re
import shlex
import time

from . import conditions as C
from . import provenance
from . import states as S
from .util import parse_duration

NAME_RE = re.compile(r"^[A-Za-z0-9_.\-]+$")


def check_name(name: str, what: str = "name") -> None:
    """Names are path segments of references (`prep`, `sweep/prep`, `@proj/prep`), so they must not
    look like ids or contain the separators."""
    if not NAME_RE.match(name) or name.isdigit():
        raise SubmitError(f"invalid {what} {name!r}: use letters, digits, '_', '.', '-' "
                          "(and not only digits, which would read as a job id)")


def check_scope(scope: str | None) -> str:
    """A scope path, 'sweep' or 'sweep/lr' (the old 'sweep::lr' is read too). Returns it normalised."""
    scope = (scope or "").strip().replace("::", "/").strip("/")
    for part in scope.split("/") if scope else []:
        check_name(part, "scope")
    return scope


def _no_run(ref: str, keys: list[str]):
    raise C.ConditionError(f"no run {ref!r}; this task's runs are: {', '.join(keys)}")


def check_project(project: str | None) -> str | None:
    """'@vision' and 'vision' are the same project; '/', ':' and '@' can't appear inside it."""
    if project is None:
        return None
    project = project.strip().removeprefix("@")
    if not project or any(c in project for c in "/:@") or project.isdigit():
        raise SubmitError(f"invalid project {project!r}: no '/', ':' or '@' (it is the first part of "
                          "references like @project/name), and not only digits")
    return project


def store_resolver(store, project, scope: str = ""):
    from .store import StoreError

    def resolver(ref) -> list[int]:
        if isinstance(ref, int):
            ref = str(ref)
        try:
            ids = store.resolve_ref(ref, project, scope)
        except StoreError as e:
            raise C.ConditionError(str(e)) from None
        for i in ids:
            if store.spec(i).get("observed"):
                raise C.ConditionError(f"{ref!r} (job {i}) observes a process nodus did not start: it cannot be a "
                                       "dependency (observation is kept apart from execution)")
        return ids
    return resolver


class SubmitError(ValueError):
    pass


def default_project(cwd: str) -> str:
    if os.environ.get("NODUS_PROJECT"):
        return os.environ["NODUS_PROJECT"]
    g = provenance._git(cwd, "rev-parse", "--show-toplevel")
    name = re.sub(r"[/:@\s]+", "-", os.path.basename(g)).strip("-") if g else ""
    return name if name and not name.isdigit() else "default"


def _duration(v) -> float | None:
    if v is None or v == "":
        return None
    return float(v) if isinstance(v, (int, float)) else parse_duration(str(v))


def command_argv(cmd, shell: bool) -> tuple[list[str], str]:
    """Return (argv, display string)."""
    if isinstance(cmd, str):
        return ["/bin/sh", "-c", cmd], cmd
    if not cmd or not all(isinstance(a, str) for a in cmd):
        raise SubmitError("a command must be a non-empty string or list of strings")
    if shell:
        text = " ".join(cmd)
        return ["/bin/sh", "-c", text], text
    return list(cmd), shlex.join(cmd)


_INTERPRETERS = re.compile(r"(python[\d.]*|pypy[\d.]*|bash|sh|zsh|perl|ruby|Rscript|node|tclsh|vivado|julia)")


def preflight(cmd, *, shell: bool = False, cwd: str | None = None, env: dict | None = None) -> list[str]:
    """Problems that would only show when the job starts: a missing working directory, program or
    script. Warnings, not refusals: an earlier job may create them. Read-only; runs nothing."""
    import shutil

    cwd = os.path.abspath(cwd or os.getcwd())
    out = []
    if not os.path.isdir(cwd):
        out.append(f"the working directory {cwd} does not exist (yet)")
    if isinstance(cmd, str) or shell:
        text = cmd if isinstance(cmd, str) else " ".join(cmd)
        try:
            words = shlex.split(text)
        except ValueError:
            return out
        # only a plain command: a pipeline, assignment or shell keyword is not checked
        if not words or any(c in text for c in "|;&$`(<>") or "=" in words[0]:
            return out
    else:
        words = list(cmd)
    if not words:
        return out
    prog = words[0]
    path = (env or os.environ).get("PATH", os.defpath)
    if "/" in prog:
        full = prog if os.path.isabs(prog) else os.path.join(cwd, prog)
        if not os.path.exists(full):
            out.append(f"the program {prog} does not exist (yet)")
        elif not os.access(full, os.X_OK) or os.path.isdir(full):
            out.append(f"{prog} is not executable")
        return out
    if shell or isinstance(cmd, str):
        import subprocess
        if subprocess.run(["/bin/sh", "-c", 'command -v "$1" >/dev/null', "sh", prog],
                          env={"PATH": path}, capture_output=True).returncode != 0:
            out.append(f"the command {prog} is not found on the job's PATH")
        return out
    if shutil.which(prog, path=path) is None:
        out.append(f"the program {prog} is not found on the job's PATH")
        return out
    if _INTERPRETERS.fullmatch(os.path.basename(prog)) and len(words) > 1:
        script = next((w for w in words[1:] if not w.startswith("-")), None)
        flags = words[1:words.index(script)] if script else []
        if script and not any(f in ("-c", "-m", "-e", "-E", "--eval", "-source", "-tclargs") for f in flags):
            full = script if os.path.isabs(script) else os.path.join(cwd, script)
            if os.path.splitext(script)[1] and not os.path.exists(full):
                out.append(f"the script {script} does not exist (yet)")
    return out


def build_condition(when: list[str], after: list[tuple[str, str]], resolver) -> str | None:
    for w in when:  # parse each on its own first: errors then point at the user's own text
        C.parse(w)
    parts = [f"({w})" for w in when] + [f"{func}({ref})" for func, ref in after]
    if not parts:
        return None
    node = C.resolve(C.parse(" && ".join(parts)), resolver)
    return C.unparse(node)


def deps_of(cond: str | None) -> list[dict]:
    if not cond:
        return []
    seen, out = set(), []
    for a in C.job_atoms(C.parse(cond)):
        key = (int(a.ref), a.func)
        if key not in seen:
            seen.add(key)
            out.append({"job": int(a.ref), "type": a.func})
    return out


def task_spec(*, argv, display, cwd, project, name=None, tags=(), when=None, time_limit=None,
              grace=30.0, tier=None, allow_daemons=False, env=None, parent=None, key=None,
              env_overrides=None, git_cache=None, scope="", priority=0, slots=1, needs=None,
              within_window=False, also_logs=None, limits=None, stall_after=None, primary=None,
              metric_specs=None) -> dict:
    if name is not None and key is None:
        check_name(name)
    extra = {"also_logs": also_logs} if also_logs else {}  # absent when unused: older records stay alike
    if stall_after is not None:
        extra["stall_after"] = check_stall_after(stall_after)
    if primary is not None:
        extra["primary"] = check_primary(primary)
    specs = check_metric_specs(metric_specs)
    if specs:
        extra["metric_specs"] = specs
    if limits:
        check_tier_for_limits(limits, tier)
        extra["limits"] = limits
    return extra | {
        "priority": check_int(priority, "priority"), "slots": check_int(slots, "slots", minimum=0),
        "needs": needs or {}, "within_window": bool(within_window),
        "kind": "task", "argv": argv, "display": display, "cwd": cwd, "project": project, "scope": scope,
        "name": name, "tags": list(tags), "when": when, "deps": deps_of(when),
        "time_limit": time_limit, "grace": grace, "tier": tier, "allow_daemons": allow_daemons,
        "parent": parent, "key": key, "env_overrides": env_overrides or {},
        "provenance": provenance.capture(argv, cwd, env or {}, git_cache),
    }


def check_stall_after(v) -> float:
    """--stall-after: how long the job may stay silent (no progress line of any kind) while running
    before it shows as stalled. Display and the stalled() condition only."""
    try:
        s = _duration(v)
    except ValueError as e:
        raise SubmitError(f"stall_after: {e}") from None
    if s is None or s <= 0:
        raise SubmitError(f"stall_after must be a positive duration (90s, 10m, 1h), not {v!r}")
    return s


def check_metric_specs(v) -> dict:
    """--metric-spec 'loss:min,target=0.05,plateau=0.1%/20' (one, or a list): {name: spec}."""
    from . import metrics as MT

    if v is None or v == () or v == []:
        return {}
    items = [v] if isinstance(v, str) else v
    if not isinstance(items, (list, tuple)):
        raise SubmitError(f"metric_spec is a spec like 'loss:min,plateau=0.1%/20', or a list of them, not {v!r}")
    out = {}
    for it in items:
        try:
            name, spec = MT.parse_spec(it)
        except (MT.SpecError, TypeError) as e:
            raise SubmitError(f"metric_spec: {e}") from None
        out[name] = spec
    return out


def check_primary(v) -> str:
    if not isinstance(v, str) or not v.strip() or len(v.strip()) > 80:
        raise SubmitError(f"primary must be progress, state, cycles or a gauge's name, not {v!r}")
    return v.strip()


def check_stall_refs(store, cond: str | None, pending: dict | None = None) -> None:
    """stalled(J) needs J to declare stall_after: otherwise nothing can ever stall, and the
    condition would only wait for J to end to be ruled out. *pending*: specs of a flow's tasks
    being created ({id: spec})."""
    if not cond:
        return
    for a in C.job_atoms(C.parse(cond)):
        if getattr(a, "func", None) != "stalled":
            continue
        jid = int(a.ref)
        spec = (pending or {}).get(jid)
        if spec is None:
            try:
                spec = store.spec(jid)
            except Exception:  # noqa: BLE001 - resolution already checked it exists
                spec = {}
        if not spec.get("stall_after"):
            raise SubmitError(f"stalled({store.label(jid) if hasattr(store, 'label') else jid}) can never be true: "
                              "that job does not declare --stall-after (stall_after), so it never stalls")


def check_also_logs(paths, cwd: str) -> list[str]:
    """Other files a job writes its output to (a tool's own log), absolute; they may not exist yet."""
    if paths is None:
        return []
    if isinstance(paths, str):
        paths = [paths]
    if not isinstance(paths, (list, tuple)) or not all(isinstance(p, str) and p.strip() for p in paths):
        raise SubmitError("also_log must be a file name or a list of file names")
    out = []
    for p in paths:
        full = os.path.normpath(os.path.join(cwd, os.path.expanduser(p.strip())))
        if full not in out:
            out.append(full)
    return out


def usable_cpus() -> list[int]:
    """The CPUs this user may run on (the scheduler's affinity mask, not just the machine's count)."""
    return sorted(os.sched_getaffinity(0))


def parse_cpu_list(text, usable: list[int] | None = None) -> list[int]:
    """taskset's list form: '0-7', '0,2,4-7', 'all' -> sorted CPU numbers, all of them usable."""
    usable = usable_cpus() if usable is None else usable
    if isinstance(text, (list, tuple)):
        cpus = set()
        for x in text:
            if isinstance(x, bool) or not isinstance(x, int):
                raise SubmitError(f"pin_cpus: {x!r} is not a CPU number")
            cpus.add(x)
    else:
        t = str(text).strip().lower().replace(" ", "")
        if t == "all":
            return list(usable)
        cpus = set()
        for part in t.split(","):
            m = re.fullmatch(r"(\d+)(?:-(\d+))?", part)
            if not m or (m.group(2) and int(m.group(2)) < int(m.group(1))):
                raise SubmitError(f"--pin-cpus: invalid CPU list {text!r} (examples: 0-7, 0,2,4-7, all)")
            cpus.update(range(int(m.group(1)), int(m.group(2) or m.group(1)) + 1))
    bad = sorted(cpus - set(usable))
    if not cpus or bad:
        raise SubmitError(f"--pin-cpus: CPU {', '.join(map(str, bad[:8])) or '?'} is not one you may use here; "
                          f"usable: {_cpu_ranges(usable)}")
    return sorted(cpus)


def _cpu_ranges(cpus: list[int]) -> str:
    out, i = [], 0
    while i < len(cpus):
        j = i
        while j + 1 < len(cpus) and cpus[j + 1] == cpus[j] + 1:
            j += 1
        out.append(str(cpus[i]) if i == j else f"{cpus[i]}-{cpus[j]}")
        i = j + 1
    return ",".join(out)


def check_limits(cpu_limit=None, memory_max=None, cpus=None, pin_cpus=None) -> dict:
    """Resource limits of a job, validated: {"cpu_limit": seconds, "memory_max": bytes or "N%",
    "cpus": count, "pin_cpus": [cpu, ...]}; only those given."""
    from .util import parse_size

    out: dict = {}
    if cpu_limit is not None:
        s = _duration(cpu_limit)
        if s is None or s < 1:
            raise SubmitError("--cpu-limit must be at least 1 second of CPU time")
        out["cpu_limit"] = s
    if memory_max is not None:
        try:
            m = parse_size(memory_max)
        except ValueError as e:
            raise SubmitError(f"--memory-max: {e}") from None
        if isinstance(m, int):
            total = os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES")
            if m < 1024 ** 2:
                raise SubmitError("--memory-max must be at least 1M")
            if m > total:
                from .util import fmt_size
                raise SubmitError(f"--memory-max {fmt_size(m)} is more than this machine has ({fmt_size(total)})")
        out["memory_max"] = m
    if cpus is not None:
        try:
            n = float(cpus)
        except (TypeError, ValueError):
            raise SubmitError(f"--cpus takes a number of CPUs (12, 0.5), not {cpus!r}; "
                              "to choose which CPUs, use --pin-cpus 0-7") from None
        usable = usable_cpus()
        if not 0.01 <= n <= len(usable):
            raise SubmitError(f"--cpus must be between 0.01 and {len(usable)} (the CPUs you may use here: "
                              f"{_cpu_ranges(usable)})")
        out["cpus"] = n
    if pin_cpus is not None:
        out["pin_cpus"] = parse_cpu_list(pin_cpus)
    return out


NEEDS_SYSTEMD = ("memory_max", "cpus")  # enforced by the job's cgroup; nothing to enforce them with otherwise


def check_tier_for_limits(limits: dict, tier: str | None) -> None:
    """Refuse limits the chosen tier cannot enforce (memory and CPU quota need the systemd tier)."""
    need = [k for k in NEEDS_SYSTEMD if k in limits]
    if not need:
        return
    from .launch import TIER_SYSTEMD, choose_tier
    try:
        chosen = choose_tier(tier)
    except Exception as e:  # noqa: BLE001
        raise SubmitError(str(e)) from None
    if chosen != TIER_SYSTEMD:
        names = " and ".join("--" + k.replace("_", "-") for k in need)
        raise SubmitError(f"{names} need the systemd tier (a cgroup enforces them), and this job would run "
                          f"detached ({'--tier detached' if tier == 'detached' else 'see nodus doctor'}); "
                          "--cpu-limit and --pin-cpus work in both tiers")
    if "memory_max" in limits and "memory" not in user_controllers():
        raise SubmitError("--memory-max needs the memory controller, which your systemd user manager is not given "
                          "here (nodus doctor)")
    if "cpus" in limits and "cpu" not in user_controllers():
        raise SubmitError("--cpus needs the cpu controller, which your systemd user manager is not given here "
                          "(nodus doctor)")


def user_controllers() -> set[str]:
    """cgroup controllers delegated to this user's systemd manager (empty if unknown)."""
    uid = os.getuid()
    try:
        with open(f"/sys/fs/cgroup/user.slice/user-{uid}.slice/user@{uid}.service/cgroup.controllers") as f:
            return set(f.read().split())
    except OSError:
        return set()


def check_int(v, what: str, minimum: int | None = None) -> int:
    if isinstance(v, bool) or not isinstance(v, (int, str)):
        raise SubmitError(f"{what} must be a whole number, not {v!r}")
    try:
        n = int(v)
    except ValueError:
        raise SubmitError(f"{what} must be a whole number, not {v!r}") from None
    if minimum is not None and n < minimum:
        raise SubmitError(f"{what} must be >= {minimum}")
    return n


def _needs(store, needs, within_window, time_limit) -> dict:
    from . import registry as R

    try:
        out = R.check_needs(store, needs)
    except R.ResourceError as e:
        raise SubmitError(str(e)) from None
    if within_window and not time_limit:
        raise SubmitError("--within-window needs a --time-limit (to know whether the job fits in the window)")
    if within_window and not out:
        raise SubmitError("--within-window only makes sense with --needs on a resource that has windows")
    return out


def submit_command(store, cmd, *, shell=False, cwd=None, project=None, name=None, tags=(),
                   when=(), after=(), time_limit=None, grace=30.0, tier=None,
                   allow_daemons=False, env=None, scope=None, env_overrides=None, priority=0, slots=1,
                   needs=None, within_window=False, also_log=(), cpu_limit=None, memory_max=None, cpus=None,
                   pin_cpus=None, stall_after=None, primary=None, metric_spec=None) -> int:
    """Submit one command. Returns its job id (the job may wait for its condition)."""
    from .scheduler import schedule_tick, tick
    from . import policy

    policy.guard("submitting")

    cwd = os.path.abspath(cwd or os.getcwd())
    env = dict(os.environ if env is None else env)
    argv, display = command_argv(cmd, shell)

    project = check_project(project or default_project(cwd))
    scope = check_scope(scope)
    cond = build_condition(list(when), list(after), store_resolver(store, project, scope))
    if env_overrides:
        env.update({k: str(v) for k, v in env_overrides.items()})
    spec = task_spec(argv=argv, display=display, cwd=cwd, project=project, scope=scope,
                     name=name, tags=tags, when=cond, time_limit=_duration(time_limit),
                     grace=float(grace), tier=tier, allow_daemons=allow_daemons, env=env,
                     priority=priority, slots=slots, needs=_needs(store, needs, within_window, _duration(time_limit)),
                     within_window=within_window, also_logs=check_also_logs(list(also_log), cwd),
                     limits=check_limits(cpu_limit, memory_max, cpus, pin_cpus),
                     stall_after=stall_after, primary=primary, metric_specs=metric_spec)
    check_stall_refs(store, cond)
    jid = store.create_job(spec, env=env)
    for t in C.time_atoms(C.parse(cond)) if cond else []:
        if t.when > time.time():
            schedule_tick(store, t.when)
    tick(store)
    return jid


# --------------------------------------------------------------------------- flows


def parse_flow_text(text: str) -> dict:
    stripped = text.lstrip()
    if not stripped:
        raise SubmitError("empty flow on stdin")
    data = None
    if stripped[0] == "{" or (stripped[0] == "[" and not stripped.startswith("[[")
                              and not re.match(r"\[\s*[A-Za-z_][\w.-]*\s*\]", stripped)):
        try:
            data = json.loads(text)
        except ValueError as e:
            raise SubmitError(f"invalid JSON flow: {e}") from None
    if data is None:
        try:
            import tomllib  # Python 3.11+
        except ImportError:  # pragma: no cover - 3.10
            try:
                import tomli as tomllib  # type: ignore
            except ImportError:
                raise SubmitError("TOML flows need Python 3.11+ or `pip install tomli`; JSON works everywhere") from None
        try:
            data = tomllib.loads(text)
        except Exception as e:  # noqa: BLE001
            raise SubmitError(f"invalid TOML flow: {e}") from None
    if isinstance(data, list):
        data = {"task": data}
    if not isinstance(data, dict):
        raise SubmitError("a flow must be a table/object with a 'task' list")
    tasks = data.get("task", data.get("tasks"))
    if not isinstance(tasks, list) or not tasks:
        raise SubmitError("a flow needs at least one [[task]]")
    return data


_PLACEHOLDER = re.compile(r"\{([A-Za-z_][A-Za-z0-9_]*)\}")


def _fmt_value(v) -> str:
    return json.dumps(v) if isinstance(v, (dict, list)) else str(v)


def _substitute(obj, values: dict):
    if isinstance(obj, str):
        return _PLACEHOLDER.sub(lambda m: _fmt_value(values[m.group(1)]) if m.group(1) in values else m.group(0), obj)
    if isinstance(obj, list):
        return [_substitute(x, values) for x in obj]
    return obj


def expand_tasks(data: dict) -> list[dict]:
    """Expand matrices. Returns tasks with keys: key, group, cmd, when-sources, options."""
    defaults = data.get("defaults", {}) or {}
    out, groups = [], {}
    allowed = {"name", "cmd", "after", "after_any", "after_fail", "when", "matrix", "cwd", "time_limit",
               "grace", "tags", "env", "tier", "allow_daemons", "shell", "priority", "slots", "needs",
               "within_window", "also_log", "cpu_limit", "memory_max", "cpus", "pin_cpus", "stall_after", "primary",
               "metric_spec"}
    for i, t in enumerate(data.get("task", data.get("tasks"))):
        if not isinstance(t, dict):
            raise SubmitError(f"task #{i + 1} must be a table")
        unknown = set(t) - allowed
        if unknown:
            raise SubmitError(f"task #{i + 1}: unknown field(s) {sorted(unknown)}")
        name = t.get("name") or f"task{i + 1}"
        check_name(name, "task name")
        if name in groups:
            raise SubmitError(f"duplicate task name {name!r}")
        if "cmd" not in t:
            raise SubmitError(f"task {name!r} has no cmd")
        merged = {**defaults, **t}
        merged["tags"] = list(defaults.get("tags", [])) + [x for x in t.get("tags", []) if x not in defaults.get("tags", [])]
        merged["env"] = {**defaults.get("env", {}), **t.get("env", {})}
        matrix = t.get("matrix") or {}
        if not isinstance(matrix, dict) or not all(isinstance(v, list) and v for v in matrix.values()):
            raise SubmitError(f"task {name!r}: matrix must map names to non-empty lists")
        combos = [dict(zip(matrix, vals)) for vals in itertools.product(*matrix.values())] if matrix else [{}]
        keys = []
        for combo in combos:
            key = name if not combo else name + "[" + ",".join(f"{k}={_fmt_value(v)}" for k, v in combo.items()) + "]"
            keys.append(key)
            out.append({**merged, "key": key, "group": name, "cmd": _substitute(merged["cmd"], combo),
                        "env": {k: _substitute(v, combo) for k, v in merged["env"].items()}, "params": combo})
        groups[name] = keys
    return out, groups


def submit_flow(store, text, *, cwd=None, project=None, name=None, tier=None, env=None,
                max_parallel=None, scope=None, priority=None) -> int:
    """Submit a flow given as TOML/JSON text or as an already-parsed dict."""
    from .scheduler import schedule_tick, tick
    from . import policy

    policy.guard("submitting")

    data = text if isinstance(text, dict) else parse_flow_text(text)
    if isinstance(text, dict):
        text = json.dumps(text)
    cwd = os.path.abspath(cwd or os.getcwd())
    env = dict(os.environ if env is None else env)
    tasks, groups = expand_tasks(data)
    by_key = {t["key"]: t for t in tasks}
    for t in tasks:  # resources: reject before anything is created
        try:
            _needs(store, t.get("needs"), t.get("within_window"), _duration(t.get("time_limit")))
        except SubmitError as e:
            raise SubmitError(f"task {t['key']!r}: {e}") from None

    project = check_project(project or data.get("project") or default_project(cwd))
    scope = check_scope(scope if scope is not None else data.get("scope"))
    if data.get("name") is not None or name is not None:
        check_name(name or data.get("name"), "flow name")
    external = store_resolver(store, project, scope)

    def names_for(ref: str) -> list[str]:
        """Sibling tasks first (by group or exact key); otherwise any job in the store, kept as
        '#<id>' so it is not mistaken for a sibling."""
        if ref in groups:
            return groups[ref]
        if ref in by_key:
            return [ref]
        base, _, member = ref.partition(":")
        if member and base in groups:  # one run of a sibling matrix task: train:0, train:lr=0.1
            keys = groups[base]
            if member.isdigit():
                return keys[int(member):int(member) + 1] or _no_run(ref, keys)
            want = set(member.split(","))
            hit = [k for k in keys if "[" in k and want <= set(k.split("[", 1)[1].rstrip("]").split(","))]
            return hit or _no_run(ref, keys)
        try:
            return [f"#{i}" for i in external(ref)]
        except C.ConditionError as e:
            raise C.ConditionError(f"{ref!r} is neither a task of this flow nor an existing job: {e}") from None

    # Parse every condition against task keys, then check the graph is acyclic.
    parsed: dict[str, object] = {}
    edges: dict[str, set[str]] = {}
    for t in tasks:
        parts = []
        if t.get("when"):
            parts.append(f"({t['when']})")
        for field, func in (("after", "ok"), ("after_any", "done"), ("after_fail", "failed")):
            refs = t.get(field) or []
            if isinstance(refs, str):
                refs = [refs]
            parts += [f"{func}({r})" for r in refs]
        if parts:
            try:
                node = C.resolve(C.parse(" && ".join(parts)), names_for)
            except C.ConditionError as e:
                raise SubmitError(f"task {t['key']!r}: {e}") from None
            # resolve() above maps names -> keys; JobAtom.ref now holds keys
            parsed[t["key"]] = node
            edges[t["key"]] = {a.ref for a in C.job_atoms(node) if not a.ref.startswith("#")}
        else:
            edges[t["key"]] = set()
        if t["key"] in edges[t["key"]]:
            raise SubmitError(f"task {t['key']!r} depends on itself")
    order = _toposort(edges)

    flow_name = name or data.get("name")
    mp = max_parallel if max_parallel is not None else data.get("max_parallel")
    git_cache: dict = {}
    with store.lock():
        flow_id = store.create_job({
            "kind": "flow", "project": project, "scope": scope, "name": flow_name, "tags": data.get("tags", []),
            "display": f"flow: {len(tasks)} tasks", "max_parallel": mp, "cwd": cwd,
            "provenance": provenance.capture([], cwd, env, git_cache), "source": text,
        }, env=env)
        ids: dict[str, int] = {}
        for key in order:
            t = by_key[key]
            shell = bool(t.get("shell")) or isinstance(t["cmd"], str)
            argv, display = command_argv(t["cmd"], shell)
            tcwd = os.path.abspath(os.path.join(cwd, t.get("cwd") or "."))
            cond = None
            if key in parsed:
                node = C.resolve(parsed[key], lambda k: [int(k[1:])] if k.startswith("#") else [ids[k]])
                cond = C.unparse(node)
            spec = task_spec(argv=argv, display=display, cwd=tcwd, project=project, name=key,
                             tags=t.get("tags", []), when=cond, time_limit=_duration(t.get("time_limit")),
                             grace=float(t.get("grace", 30)), tier=t.get("tier") or tier,
                             allow_daemons=bool(t.get("allow_daemons", False)), env=env,
                             parent=flow_id, key=key, env_overrides=t.get("env") or {},
                             git_cache=git_cache, scope=scope, priority=t.get("priority", priority or 0),
                             slots=t.get("slots", 1),
                             needs=_needs(store, t.get("needs"), t.get("within_window"), _duration(t.get("time_limit"))),
                             within_window=bool(t.get("within_window")),
                             also_logs=check_also_logs(t.get("also_log"), tcwd),
                             limits=check_limits(t.get("cpu_limit"), t.get("memory_max"), t.get("cpus"),
                                                 t.get("pin_cpus")),
                             stall_after=t.get("stall_after"), primary=t.get("primary"),
                             metric_specs=t.get("metric_spec"))
            spec["params"] = t.get("params") or {}
            check_stall_refs(store, cond)
            ids[key] = store.create_job(spec, env=None)  # env comes from the flow's env.json
            for ta in C.time_atoms(parsed[key]) if key in parsed else []:
                if ta.when > time.time():
                    schedule_tick(store, ta.when)
        store.refresh(flow_id)
    tick(store)
    return flow_id


def _toposort(edges: dict[str, set[str]]) -> list[str]:
    indeg = {k: len(v) for k, v in edges.items()}
    users: dict[str, list[str]] = {k: [] for k in edges}
    for k, deps in edges.items():
        for d in deps:
            users[d].append(k)
    ready = [k for k in edges if indeg[k] == 0]
    order = []
    while ready:
        k = ready.pop(0)
        order.append(k)
        for u in users[k]:
            indeg[u] -= 1
            if indeg[u] == 0:
                ready.append(u)
    if len(order) != len(edges):
        cyc = sorted(k for k in edges if indeg[k] > 0)
        raise SubmitError(f"the flow has a dependency cycle among: {', '.join(cyc[:10])}")
    return order


def is_terminal(state: str) -> bool:
    return state in S.TERMINAL
