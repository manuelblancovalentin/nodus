"""The `nodus` command line."""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time

from . import __version__
from . import conditions as C
from . import policy
from . import states as S
from .util import fmt_duration, fmt_time, read_json

SYM = {
    S.WAITING: "…", S.STARTING: "◌", S.RUNNING: "▶", S.STOPPING: "■", S.RUNNING_UNSUPERVISED: "▶!",
    S.SUCCEEDED: "✓", S.FAILED: "✗", S.CANCELLED: "⊘", S.TIMED_OUT: "⏱", S.FAILED_TO_START: "✗",
    S.LOST: "?", S.UNKNOWN: "?", S.DEPENDENCY_FAILED: "⊘", S.SKIPPED: "↷",
}
COLOR = {
    S.SUCCEEDED: "32", S.FAILED: "31", S.FAILED_TO_START: "31", S.TIMED_OUT: "31", S.RUNNING: "36",
    S.STARTING: "36", S.STOPPING: "33", S.RUNNING_UNSUPERVISED: "35", S.LOST: "35", S.UNKNOWN: "35",
    S.CANCELLED: "90", S.DEPENDENCY_FAILED: "90", S.SKIPPED: "90", S.WAITING: "33",
}


FORCE_COLOR: bool | None = None  # the TUI forces ANSI colours to render CLI views


def _use_color(stream=sys.stdout) -> bool:
    if FORCE_COLOR is not None:
        return FORCE_COLOR
    return stream.isatty() and os.environ.get("NO_COLOR") is None and os.environ.get("TERM") != "dumb"


def paint(state: str, text: str | None = None) -> str:
    text = state if text is None else text
    if not _use_color():
        return text
    return f"\033[{COLOR.get(state, '0')}m{text}\033[0m"


def die(msg: str, code: int = 2) -> int:
    print(f"nodus: {msg}", file=sys.stderr)
    return code


def _store(args):
    from . import stores
    from .store import Store

    st = Store(args.home)
    stores.touch(st.home)
    return st


def cmd_agents(args) -> int:
    from . import agents as AG

    if args.action == "snippet":
        print(AG.SNIPPET, end="")
        return 0
    if args.action == "path":
        print(AG.skills_dir() or "")
        return 0 if AG.skills_dir() else 1
    dest = AG.destination(args.agent, args.project_dir, args.dir)
    try:
        done = AG.install(dest, dry_run=args.dry_run)
    except RuntimeError as e:
        return die(str(e))
    verb = "would be " if args.dry_run else ""
    for name, what in done:
        print(f"{name}: {verb}{what}")
    print(f"skills {'would go' if args.dry_run else 'are'} in {dest}", file=sys.stderr)
    if not args.dry_run and not args.quiet:
        print("Also add `nodus agents snippet` to the project's AGENTS.md or CLAUDE.md, for agents that "
              "do not read skills.", file=sys.stderr)
    return 0


def cmd_recap(args) -> int:
    from . import recap as RC
    from .util import parse_duration

    store = _store(args)
    now = time.time()
    if args.since:
        try:
            since = now - parse_duration(args.since)
        except ValueError:
            try:
                since = C.parse_time(args.since, now)
            except Exception as e:  # noqa: BLE001
                return die(f"--since takes a duration (8h, 2d) or a time (\"09:00\", \"2026-12-18 09:00\"): {e}")
    else:
        since = RC.last_seen(store.home)
        if since is None:
            since = now - 86400
    s = RC.summary(store, since, now, project=args.project)
    # Only a person reading it counts as looking: --json and output to a pipe or a file (agents,
    # scripts) never move the mark, or the panel would never have anything to show them.
    if args.mark or (not args.keep and not args.json and sys.stdout.isatty()):
        RC.mark_seen(store.home, now)
    if args.json:
        print(json.dumps(policy.redact(s)))
        return 0
    print(f"since {fmt_time(since)}:")
    for title, key in (("completed", "succeeded"), ("failed or stopped", "failed"), ("running", "running")):
        items = s[key]
        print(paint({"failed": S.FAILED, "succeeded": S.SUCCEEDED}.get(key, S.RUNNING), f"  {len(items)} {title}"))
        for it in items[:args.limit]:
            extra = "" if it["state"] in (S.SUCCEEDED, S.RUNNING) else f"  {it['state']}"
            print(f"    {it['label']}{extra}")
        if len(items) > args.limit:
            print(f"    …and {len(items) - args.limit} more")
    return 0


def cmd_stores(args) -> int:
    from . import stores as R
    from .store import default_home

    if args.forget:
        if not R.forget(args.forget):
            return die(f"not a known store: {args.forget}")
        print(f"forgot {args.forget} (its files are untouched)")
        return 0
    known = R.known()
    here = os.path.abspath(args.home) if args.home else default_home()
    known.setdefault(here, {})
    rows = []
    for path, rec in sorted(known.items(), key=lambda kv: (kv[0] != here, -(kv[1].get("last") or 0))):
        info = R.describe(path)
        rows.append({**info, "last_used": rec.get("last"), "current": path == here})
    if args.json:
        print(json.dumps(policy.redact(rows), default=str))
        return 0
    for r in rows:
        mark = "*" if r["current"] else " "
        if not r["exists"]:
            print(f"{mark} {r['path']}  (gone)")
            continue
        if "error" in r:
            print(f"{mark} {r['path']}  ({r['error']})")
            continue
        st = r["states"]
        active = sum(st.get(s, 0) for s in S.ACTIVE)
        used = f"used {fmt_time(r['last_used'])}" if r.get("last_used") else "not used from here yet"
        print(f"{mark} {r['path']}  {r['jobs']} jobs, {active} active, {len(r['projects'])} projects; {used}")
        if args.projects:
            for name, p in r["projects"].items():
                print(f"      {name:<24} {p['jobs']:>6} jobs  {p['active']:>4} active  {p['archived']:>6} archived")
    return 0


def _resolve(store, values: list[str], args=None, anywhere: bool = False) -> list[int]:
    """Job references -> ids: 12, name, scope/name, flow/task, @project/scope/name, flow/task:0.

    Names are looked up in ``-p``/``-s`` when the command has them, else in the folder's default
    project. With *anywhere* (commands that only read), a name not found there but unique in the
    whole store means that job, with a note on stderr; never for commands that change a job."""
    from .jobspec import check_scope, default_project
    from .store import StoreError

    given = getattr(args, "project", None)
    project = (given or default_project(os.getcwd())).removeprefix("@")
    scope = check_scope(getattr(args, "scope", None) or "") if getattr(args, "scope", None) else ""
    out: list[int] = []
    for v in values:
        try:
            found = store.resolve_ref(v, project, scope)
        except StoreError as e:
            if not (anywhere and not given and str(e).startswith("no job named")):
                raise
            found = _anywhere(store, v, e)
        for i in found:
            if i not in out:
                out.append(i)
    return out


def _anywhere(store, ref: str, err) -> list[int]:
    """*ref* (a name, or scope/name) in any project, if it names jobs at only one place."""
    ref = ref.strip()
    if ref.startswith("@") or ":" in ref:
        raise err
    rows = store.db.execute("SELECT id, project, scope, name FROM jobs WHERE parent IS NULL AND name=? "
                            "ORDER BY id DESC", (ref.split("/")[-1],)).fetchall()
    places: dict[str, int] = {}
    for r in rows:
        path = store.path(r["project"], r["scope"], r["name"])
        if path.endswith("/" + ref):
            places.setdefault(path, r["id"])  # the latest at each place
    if len(places) != 1:
        if places:
            raise ValueError(f"{err} (there are jobs named {ref!r} at {', '.join(sorted(places))}; name one)")
        raise err
    (path, jid), = places.items()
    print(f"nodus: {ref!r} is {path} (job {jid}), the only job of that name", file=sys.stderr)
    return [jid]


def _one(store, value: str, args=None, anywhere: bool = False) -> int:
    ids = _resolve(store, [value], args, anywhere)
    if len(ids) != 1:
        names = ", ".join(store.label(i) for i in ids[:6]) + (" ..." if len(ids) > 6 else "")
        raise ValueError(f"{value!r} matches {len(ids)} jobs ({names}); name one of them")
    return ids[0]


def _duration(text: str) -> float:
    """argparse type: 90, 90s, 15m, 2h, 1h30m, 1d (a bare number is seconds)."""
    from .util import parse_duration

    try:
        return parse_duration(text)
    except ValueError as e:
        raise argparse.ArgumentTypeError(str(e)) from None


def _ref_opts(sp) -> None:
    """-p/-s for commands that take jobs: where a job's name is looked up."""
    sp.add_argument("-p", "--project", help="look names up in this project (default: $NODUS_PROJECT, git repo name, "
                                            "or 'default')")
    sp.add_argument("-s", "--scope", help="... and in this scope, then the scopes around it")


def _one_line(cmd: str | None) -> str:
    lines = (cmd or "").strip().splitlines() or [""]
    return lines[0] + (" …" if len(lines) > 1 else "")


def _elapsed(row) -> float | None:
    if not row["started"]:
        return None
    return (row["ended"] or time.time()) - row["started"]


# --------------------------------------------------------------------------- submit / run


def cmd_submit(args) -> int:
    from .api import exit_code_for, wait
    from .jobspec import SubmitError, preflight, submit_command, submit_flow

    store = _store(args)
    command = args.command[1:] if args.command[:1] == ["--"] else args.command
    try:
        if not command:
            if sys.stdin.isatty():
                return die("nothing to submit: give a command (nodus submit -- CMD ...) "
                           "or pipe a flow on stdin (nodus submit < flow.toml)")
            text = sys.stdin.read()
            jid = submit_flow(store, text, project=args.project, name=args.name, tier=args.tier,
                              max_parallel=args.max_parallel, scope=args.scope, priority=args.priority)
        else:
            if len(command) == 1 and not args.shell and any(c in command[0] for c in " |&;<>$`*?"):
                return die(f"{command[0]!r} looks like a shell command line. Use --shell to run it "
                           "through /bin/sh, or pass the arguments separately")
            problems = preflight(command, shell=args.shell, cwd=args.cwd)
            for w in problems:
                print(f"nodus: warning: {w}" + ("" if args.strict else " (submitting anyway; --strict refuses)"),
                      file=sys.stderr)
            if problems and args.strict:
                return die("not submitted (--strict)")
            after = [("ok", a) for a in args.after] + [("done", a) for a in args.after_any] + \
                    [("failed", a) for a in args.after_fail]
            jid = submit_command(store, command, shell=args.shell, project=args.project, name=args.name,
                                 tags=args.tag, when=args.when, after=after, time_limit=args.time_limit,
                                 grace=args.grace, tier=args.tier, allow_daemons=args.allow_daemons,
                                 cwd=args.cwd, scope=args.scope, priority=args.priority or 0,
                                 slots=args.slots, needs=args.needs, within_window=args.within_window,
                                 also_log=args.also_log, cpu_limit=args.cpu_limit, memory_max=args.memory_max,
                                 cpus=args.cpus, pin_cpus=args.pin_cpus, stall_after=args.stall_after,
                                 primary=args.primary, metric_spec=args.metric_spec or None)
        if args.on_end:
            hook = submit_command(store, [args.on_end], shell=True, project=args.project,
                                  name=f"{args.name}.on-end" if args.name else None, scope=args.scope,
                                  tags=["on-end"], when=[f"done({jid})"], tier=args.tier, cwd=args.cwd, slots=0,
                                  env_overrides={"NODUS_ENDED_JOB": str(jid)})
            if not args.quiet:
                print(f"nodus: job {hook} runs --on-end when job {jid} ends", file=sys.stderr)
    except (SubmitError, C.ConditionError, ValueError, RuntimeError) as e:
        return die(str(e))
    st = store.refresh(jid)
    if args.json and not args.wait:
        print(json.dumps({"id": jid, "ref": store.ref_of(jid), "state": st["state"]}))
    elif not args.quiet:
        ref = store.ref_of(jid)
        pretty = f"job {jid}" + (f" {ref}" if ref != str(jid) else "") + f" {paint(st['state'])}" + (f" ({st['tasks']} tasks)" if st.get("kind") == "flow" else "")
        if args.wait:
            print(pretty, file=sys.stderr)
        else:  # scripts get the bare id: A=$(nodus submit -- ...)
            print(pretty if sys.stdout.isatty() else jid)
    if not args.wait:
        return 0
    res = wait([jid], store, on_change=None)[jid]
    if args.json:
        print(json.dumps(policy.redact(res), default=str))
    elif not args.quiet:
        ev = "" if not res["evidence"] else policy.HIDDEN if policy.progress_only() else "; ".join(res["evidence"])
        print(f"job {jid} {paint(res['state'])}" + (f": {ev}" if ev else ""), file=sys.stderr)
    return exit_code_for(res)


# --------------------------------------------------------------------------- ls


def _rows(store, args):
    q, params = "SELECT * FROM jobs WHERE 1=1", []
    if not args.archived:
        q += " AND archived=0"
    if not args.all:
        q += " AND parent IS NULL"
    if args.project:
        q += " AND project=?"
        params.append(args.project)
    if args.state:
        wanted = args.state.split(",")
        if "active" in wanted:
            wanted = [w for w in wanted if w != "active"] + list(S.ACTIVE)
        q += " AND state IN (%s)" % ",".join("?" * len(wanted))
        params += wanted
    if args.scope is not None:
        from .jobspec import check_scope

        sc = check_scope(args.scope)
        q += " AND (scope=? OR scope LIKE ?)"
        params += [sc, sc + "/%"]
    if args.tag:
        q += " AND tags LIKE ?"
        params.append(f'%"{args.tag}"%')
    q += " ORDER BY id DESC LIMIT ?"
    params.append(args.limit)
    return list(reversed(store.db.execute(q, params).fetchall()))


def _shown_state(r) -> str:
    """'queued' for a ready job held back by slots or max_parallel, 'held' for one only a newer nodus
    may start (the state is still waiting)."""
    label = S.wait_label(r["state"], r["queue"])
    if label:
        return label
    return r["state"] + ("*" if r["resolved"] else "")


def _no_logs() -> bool:
    from . import policy

    return policy.no_logs()


def cmd_ls(args) -> int:
    from .scheduler import refresh_or_tick

    store = _store(args)
    refresh_or_tick(store)
    rows = _rows(store, args)
    if args.json:
        from . import milestones as MS
        now = time.time()
        print(json.dumps(policy.redact([dict(r) | {"tags": json.loads(r["tags"]),
                                                   "evidence": json.loads(r["evidence"] or "[]"),
                                                   "progress": MS.job_json(store, r["id"], r["state"],
                                                                           r["started"], now, series=False)}
                                        for r in rows]), default=str))
        return 0
    if not rows:
        print("no jobs" + (" (use --all to include flow tasks)" if not args.all else ""), file=sys.stderr)
        return 0
    show_pri = any(r["priority"] for r in rows)
    from . import milestones as MS

    prog = {r["id"]: MS.summary(store, r["id"], r["state"]) for r in rows}
    show_prog = any(prog.values())
    now = time.time()
    stalls = {r["id"]: MS.stall(prog[r["id"]], MS.stall_after_of(store, r["id"]), r["started"], now, True)
              for r in rows if r["state"] in S.LAUNCHED}
    head = ("ID", "STATE", "PROJECT", "NAME", "SUBMITTED", "ELAPSED", "CPU", "COMMAND")
    if show_prog:
        head = head[:6] + ("PROGRESS",) + head[6:]
    table = []
    for r in rows:
        state = _shown_state(r)
        if stalls.get(r["id"]):
            state += f" · stalled {fmt_duration(stalls[r['id']]['silent_s'])}"
        name = "/".join(x for x in (r["scope"], r["name"]) if x) or "-"
        if show_pri and r["priority"]:
            name += f" (p{r['priority']})"
        row = [str(r["id"]), state, r["project"], name, fmt_time(r["created"])[5:16], fmt_duration(_elapsed(r)),
               fmt_duration(r["cpu_s"]) if r["cpu_s"] is not None else "-",
               policy.HIDDEN if policy.progress_only() else _one_line(r["cmd"])]
        if show_prog:
            pg = prog[r["id"]]
            row.insert(6, _progress_cell(pg, r["state"]) if pg else "")
        table.append(tuple(row))
    widths = [max(len(head[i]), *(len(t[i]) for t in table)) for i in range(len(head) - 1)]
    cols = os.get_terminal_size().columns if sys.stdout.isatty() else 10_000
    print("  ".join(h.ljust(w) for h, w in zip(head, widths)) + "  " + head[-1])
    for t, r in zip(table, rows):
        line = "  ".join(c.ljust(w) for c, w in zip(t, widths)) + "  " + t[-1]
        line = line[:cols]
        if _use_color():
            line = line.replace(t[1], paint(r["state"], t[1]), 1)
            if show_prog and t[6]:
                pg = prog[r["id"]]
                line = line.replace(t[6][:_BAR_W], MS.ansi_bar(pg["fraction"], _BAR_W, r["state"]), 1)
        print(line)
    return 0


_BAR_W = 12


def _progress_cell(pg: dict, state: str) -> str:
    """Plain text: a bar of _BAR_W cells (coloured later when the terminal allows), the percentage,
    and the current milestone with its count."""
    from . import milestones as MS

    f = pg["fraction"]
    bar = "".join(t for t, _ in MS.bar_segments(f, _BAR_W, state))
    pct = f"{f * 100:3.0f}%" if f is not None else "   …"
    other = MS.primary_text(pg, time.time(), state not in S.TERMINAL)
    if other:
        return f"{bar} {other if len(other) <= 48 else other[:47] + '…'}"
    cur = next((m for m in pg["milestones"] if m["current"]), None)
    extra = ""
    if cur and (cur["name"] or cur["count"]) and state not in S.TERMINAL:
        extra = " " + " ".join(x for x in (cur["name"], cur["count"]) if x)
    best = MS.best_text(pg)
    if best:
        extra += " · " + best
    return f"{bar} {pct}{extra}"


# --------------------------------------------------------------------------- show


def _limits_view(spec: dict, st: dict, atts: list) -> dict | None:
    """The job's limits with what it used: the spec's, the last attempt's record, the live CPU."""
    lim = spec.get("limits")
    if not lim:
        return None
    out = dict(lim)
    ex = (atts[-1]["exit"] or {}) if atts else {}
    used = (ex.get("limits") or {}).get("cpu_used_s")
    out["cpu_used_s"] = used if used is not None else st.get("cpu_s")
    if (ex.get("limits") or {}).get("oom_kills"):
        out["oom_kills"] = ex["limits"]["oom_kills"]
    if st.get("memory_peak_bytes"):
        out["memory_peak_bytes"] = st["memory_peak_bytes"]
    return out


def _show_progress(store, jid: int, st: dict, p) -> None:
    from . import milestones as MS

    pg = MS.summary(store, jid, st["state"])
    now = time.time()
    running = st["state"] in S.LAUNCHED
    sa = MS.stall_after_of(store, jid)
    stalled = MS.stall(pg, sa, st.get("started"), now, running)
    if stalled:
        p(f"  stalled    {paint(S.STOPPING, 'since ' + fmt_time(stalled['since'])[11:19])}: silent "
          f"{fmt_duration(stalled['silent_s'])}, limit {fmt_duration(sa)} (still running; nothing was done to it)")
    if not pg:
        return
    if pg["milestones"] or pg["fraction"] is not None:
        _show_bars(pg, st, p)
    if pg.get("state"):
        s = pg["state"]
        shown = [n for _, n in s["changes"][-6:]]
        recent = ("… → " if s["count"] > len(shown) else "") + " → ".join(shown)
        p(f"  state      {MS.state_text(s, now) if running else s['name']}"
          + (f"   ({s['count']} states: {recent})" if s["count"] > 1 else ""))
    if pg.get("cycles"):
        p(f"  cycles     {MS.cycles_text(pg['cycles'], now)}")
    for name, g in (pg.get("gauges") or {}).items():
        p(f"  gauge      {MS.gauge_text(name, g)}   (min {MS._num(g['min'])}, max {MS._num(g['max'])})")
    if pg.get("metrics"):
        from . import metrics as MT

        for name, m in pg["metrics"].items():
            p(f"  metric     {MT.text(name, m)}")
            if not m.get("hidden"):
                spark = MT.sparkline(m, 48)
                spec = MT.spec_text(name, m["spec"]) if m.get("spec") else None
                p(f"             {spark}  {m['n']:,} points, low {MT.num(m['low'])}, high {MT.num(m['high'])}"
                  + (f"   ({spec}, from {m['spec_source']})" if spec else ""))
    if sa and pg.get("last_t") and running and not stalled:
        p(f"  last sign  {fmt_duration(now - pg['last_t'])} ago (stalled after {fmt_duration(sa)})")
    if pg.get("checks"):
        p(f"  checks     {MS.checks_line(pg['checks'])}")
        w = min(32, max(len(c["name"]) for c in pg["checks"]))
        for c in pg["checks"]:
            mark = MS.CHECK_MARK.get(c["result"], "?")
            word = "" if c["result"] in MS.CHECK_MARK else f"  {c['result']}"
            p(f"     {paint(_CHECK_STATE.get(c['result'], 'unknown'), mark)} {c['name'][:w]:<{w}}{word}"
              + (f"  {c['message']}" if c.get("message") else ""))


_CHECK_STATE = {"passed": S.SUCCEEDED, "failed": S.FAILED, "skipped": S.SKIPPED}


def _show_bars(pg: dict, st: dict, p) -> None:
    from . import milestones as MS

    from . import forecast

    color = _use_color()
    f = pg["fraction"]
    now = time.time()
    est = MS.eta_of(pg, st["state"], now)
    bar = MS.ansi_bar(f, 24, st["state"]) if color else "".join(t for t, _ in MS.bar_segments(f, 24, st["state"]))
    p(f"  progress   {bar} " + (f"{f * 100:.0f}%" if f is not None else "…")
      + (f"   {MS.eta_text(est)}" if est else "") + (f"   {pg['message']}" if pg.get("message") else ""))
    ms = pg["milestones"]
    per = forecast.steps(pg, now) if st["state"] in S.LAUNCHED and not pg.get("flow") else {}
    if len(ms) > 1 or (ms and ms[0]["name"]):
        w = min(24, max(len(m["name"]) for m in ms))
        for m in ms:
            mf = m["fraction"]
            ms_state = m["state"] if not m["closed"] else ("cancelled" if m["short"] else "succeeded")
            b = MS.ansi_bar(mf, 16, ms_state) if color else "".join(t for t, _ in MS.bar_segments(mf, 16, ms_state))
            mark = "▸" if m["current"] else (" " if not m["closed"] else "✓")
            note = "  moved on" if m["short"] else ""
            p(f"     {mark} {m['name'][:w] or '-':<{w}} {b} " + (f"{mf * 100:3.0f}%" if mf is not None else "   ·")
              + (f"  {m['count']}" if m["count"] else "") + note
              + (f"  eta {forecast.text(per[m['name']], fmt_duration)}" if m["name"] in per else ""))


def explain_condition(store, jid: int, cond: str, lookup=None, now: float | None = None) -> str:
    """A job's condition with each part's state, and the countdown of any delay() in it. A condition
    this version cannot read (written by a newer nodus) is shown as written."""
    try:
        node = C.parse(cond)
    except C.ConditionError:
        return f"{cond}  (written by a newer nodus; not evaluated here)"
    clock = C.Clock.from_events(store.events(jid)) if C.delays(node) else None
    from . import policy

    return C.explain(node, lookup or _lookup_fn(store), now=now, label=store.label, clock=clock,
                     paths=not policy.progress_only())


def _lookup_fn(store):
    from .scheduler import check_of, progress_of

    def lookup(jid):
        r = store.db.execute("SELECT state, attempts FROM jobs WHERE id=?", (jid,)).fetchone()
        return (r["state"], r["attempts"] > 0) if r else (S.LOST, False)
    lookup.check = lambda jid, name: check_of(store, jid, name)
    lookup.progress = lambda jid, atom: progress_of(store, jid, atom)
    return lookup


def cmd_show(args) -> int:
    from .scheduler import refresh_or_tick

    store = _store(args)
    refresh_or_tick(store)
    try:
        jid = _one(store, args.id, args, anywhere=True)
        spec = store.spec(jid)
    except Exception as e:  # noqa: BLE001
        return die(str(e))
    st = store.refresh(jid, spec)
    atts = []
    for n in store.attempts(jid):
        ad = store.attempt_dir(jid, n)
        atts.append({"attempt": n, "dir": ad, "intent": read_json(os.path.join(ad, "intent.json")),
                     "shim": read_json(os.path.join(ad, "shim.json")), "exit": read_json(os.path.join(ad, "exit.json"))})
    if args.json:
        q = store.db.execute("SELECT queue FROM jobs WHERE id=?", (jid,)).fetchone()
        if q and q["queue"] and st.get("state") == S.WAITING:  # why it is not starting, as the text says
            st = dict(st, waiting=S.wait_label(S.WAITING, q["queue"]), queue=q["queue"])
        from . import milestones as MS
        progress = MS.job_json(store, jid, st["state"], st.get("started"), time.time())
        lv = _limits_view(spec, st, atts)
        if lv:
            st = dict(st, limits=lv)
        print(json.dumps(policy.redact({"spec": {k: v for k, v in spec.items() if k != "source"}, "status": st,
                                        "progress": progress, "attempts": atts, "events": store.events(jid)}),
                         default=str, indent=1))
        return 0
    p = print
    kind = "flow" if spec.get("kind") == "flow" else "job"
    p(f"{kind} {jid}{' ' + spec['name'] if spec.get('name') else ''}   {paint(st['state'])}"
      + ("   (resolved by user; recorded: " + st["recorded_state"] + ")" if st.get("resolved") else ""))
    p(f"  project    {spec['project']}" + (f"   tags: {', '.join(spec['tags'])}" if spec.get("tags") else ""))
    if spec.get("name") or spec.get("parent") is not None:
        p(f"  ref        {store.ref_of(jid)}")
    if spec.get("parent"):
        p(f"  flow       {spec['parent']}")
    hide = policy.progress_only()  # commands, directories, git, evidence, paths: hidden (policy.redact)
    p(f"  command    {policy.HIDDEN if hide else spec.get('display')}")
    if spec.get("cwd"):
        p(f"  cwd        {policy.HIDDEN if hide else spec['cwd']}")
    if spec.get("when"):
        p(f"  condition  {explain_condition(store, jid, spec['when'])}")
        met = [e for e in store.events(jid) if e.get("type") == "condition_met"]
        if met:
            late = max((met[-1].get("late_s") or {}).values(), default=0)
            p(f"  started on {met[-1]['condition']}"
              + (f"  ({C.fmt_seconds(late)} after its delay ended: nothing ran nodus sooner)" if late >= 60 else ""))
    if kind == "job" and (st.get("priority") or spec.get("slots", 1) != 1):
        p(f"  priority   {st.get('priority', 0)}   slots {spec.get('slots', 1)}")
    if spec.get("needs"):
        row = store.db.execute("SELECT alloc FROM jobs WHERE id=?", (jid,)).fetchone()
        alloc = json.loads(row["alloc"]) if row and row["alloc"] else {}
        parts = []
        for name, k in spec["needs"].items():
            devs = (alloc.get(name) or {}).get("devices")
            parts.append(f"{name}={k}" + (f" (devices {','.join(devs)})" if devs else ""))
        p(f"  needs      {', '.join(parts)}" + ("   within its window" if spec.get("within_window") else ""))
    q = store.db.execute("SELECT queue FROM jobs WHERE id=?", (jid,)).fetchone()
    if q and q["queue"]:
        p(f"  {S.wait_label(S.WAITING, q['queue']):<10} {q['queue']}")
    if st["state"] == S.WAITING and kind == "job":
        from . import milestones as MS

        soon = MS.start_eta(store, jid, time.time())
        if soon:
            p(f"  expected   can start in ~{fmt_duration(soon)} (rough: a straight line through the progress of what it "
              "waits on)")
    if spec.get("observed"):
        from .adoption import observation

        o = observation(store, jid)
        comp = o["completion"]
        p("  observed   not started by nodus; never signalled, scheduled or retried by it")
        p(f"  outcome    from: {'its owner' + chr(39) + 's completion record ' + comp['path'] if comp else 'nothing configured: when it ends, only the observation ends (unknown)'}")
        p(f"  logical    job {store.ref_of(jid)}" + (f", external id {o['external_id']}" if o["external_id"] else "")
          + f", {len(o['attempts'])} observed attempt(s)")
        for a in o["attempts"]:
            par = a["parent"] or {}
            parent = (f"parent pid {par['pid']}" + (f" (observed as job {par['observed_job']})"
                      if par.get("observed_job") else " (not observed)")) if par else "parent unknown"
            us = a["usage"]
            acct = (f"cpu {fmt_duration(us['cpu_s'])} {us.get('accounting')}" if us.get("cpu_s") is not None
                    else f"cpu {us.get('accounting')}")
            p(f"    #{a['attempt']:<3} pid {a['pid']} on {a['hostname']} (start {a['starttime']})"
              + (f", external attempt {a['external_attempt']}" if a["external_attempt"] else "")
              + f": {'alive' if a['process_alive'] else 'gone'}{', watched' if a['watched'] else ''}"
              + (f", {a['children_alive']} child process(es)" if a["children_alive"] else "")
              + f"; {parent}; {acct}" + (f"; {a['outcome']}" if a["outcome"] else ""))
        p(f"  depends    {o['dependencies']}")
    p(f"  submitted  {fmt_time(spec['created'])}")
    if st.get("started"):
        p(f"  started    {fmt_time(st['started'])}")
    if st.get("ended"):
        p(f"  ended      {fmt_time(st['ended'])}   elapsed {fmt_duration(st['ended'] - (st.get('started') or st['ended']))}")
    if st.get("cpu_s") is not None:
        mem = ""
        if st.get("memory_peak_bytes"):
            mem = f"   memory peak {st['memory_peak_bytes'] / 2**20:.1f} MiB"
        elif st.get("maxrss_kb"):
            mem = f"   max RSS {st['maxrss_kb'] / 1024:.1f} MiB"
        p(f"  cpu        {st['cpu_s']:.2f} s ({st.get('cpu_source')}){mem}")
    if (st.get("attempts") or 0) > 1 or (kind == "flow" and st.get("cpu_s_total") is not None):
        p(f"  usage      all attempts ({st.get('attempts')}): cpu {_hours(st.get('cpu_s_total'))}, "
          f"wall {_hours(st.get('wall_s_total'))}")
    for e in st.get("evidence", [])[:1] if hide else st.get("evidence", []):
        p(f"  evidence   {policy.HIDDEN if hide else e}")
    lv = _limits_view(spec, st, atts)
    if lv:
        from .util import fmt_size
        parts = []
        if "cpu_limit" in lv:
            parts.append(f"cpu {_hours(lv.get('cpu_used_s'))} of {fmt_duration(lv['cpu_limit'])}")
        if "memory_max" in lv:
            peak = lv.get("memory_peak_bytes")
            parts.append(f"memory {fmt_size(lv['memory_max'])}" + (f" (peak {fmt_size(peak)})" if peak else ""))
        if "cpus" in lv:
            parts.append(f"cpus {lv['cpus']:g}")
        if "pin_cpus" in lv:
            from .jobspec import _cpu_ranges
            parts.append(f"pinned {_cpu_ranges(lv['pin_cpus'])}")
        p("  limits     " + "   ".join(parts))
    _show_progress(store, jid, st, p)
    if kind == "flow":
        p(f"  tasks      {st.get('tasks')}" + (f"   max_parallel {spec['max_parallel']}" if spec.get("max_parallel") else ""))
        p(f"  (see `nodus tree {jid}`)")
        return 0
    pv = spec.get("provenance") or {}
    g = None if hide else pv.get("git")
    if g:
        p(f"  git        {g.get('commit', '')[:12]} on {g.get('branch')}{' (dirty ' + g.get('diff_sha256', '') + ')' if g.get('dirty') else ''}  {g.get('root')}")
    p(f"  host       {pv.get('host')} as {pv.get('user')}")
    from .store import attempt_usage

    for a in atts:
        i, ex = a["intent"] or {}, a["exit"] or {}
        tier = i.get("tier", "?") + (f" {i['unit']}" if i.get("unit") else "")
        outcome = (f"exit {ex.get('exit_code')}" if ex.get("signal") is None else f"signal {ex.get('signal')}") if ex else "-"
        u = attempt_usage(a["dir"])
        use = f"  cpu {_hours(u['cpu_s'])}  wall {_hours(u['wall_s'])}" if u["final"] else ""
        why = f"  ({i['origin']}, env: {i.get('env_source')})" if i.get("origin") else ""
        if i.get("observed"):
            o = i["observed"]
            why = f"  (observed pid {o['pid']} on {o.get('hostname')}, start {o.get('starttime')})"
        p(f"  attempt {a['attempt']}  {fmt_time(i.get('t'))}  {tier}  {outcome}{use}{why}")
    for e in store.events(jid):
        if e["type"] == "rerun_requested":
            by = e.get("requested_by") or {}
            diff = "" if hide else ", ".join(f"{k}: {v[0]!r} -> {v[1]!r}" for k, v in (e.get("env_changed") or {}).items())
            p(f"  rerun      requested {fmt_time(e['t'])} by {by.get('user')}@{by.get('host')}"
              + (" (condition ignored)" if e.get("ignore_condition") else "")
              + "; runs with the requester's environment" + (f", differing from the submission in {diff}" if diff else
                                                             ", same allow-listed values as the submission")
              + (f"; variables added: {', '.join(e['env_names_added'][:8])}" if e.get("env_names_added") else "")
              + (f"; removed: {', '.join(e['env_names_removed'][:8])}" if e.get("env_names_removed") else ""))
        elif e["type"] in ("rerun_withdrawn", "resolved"):
            p(f"  {e['type'].replace('_', ' '):<10} {fmt_time(e['t'])}  {e.get('reason') or e.get('note') or e.get('as') or ''}")
    if atts and (spec.get("observe") or {}).get("no_log"):
        p("  log        not recorded (adopted with --no-log)")
    elif atts:
        from .jobfiles import log_path

        p(f"  log        {policy.HIDDEN if hide else log_path(os.path.join(atts[-1]['dir'], 'output.log'))}"
          + ("  (not shown: no-logs mode)" if _no_logs() and not hide else ""))
    for i, x in enumerate(spec.get("also_logs") or [], 1):
        p(f"  {'also logs' if i == 1 else '':<10} " + (policy.HIDDEN if hide else
          f"--file {i}: {x}" + ("" if os.path.exists(x) else "  (not written yet)")))
    return 0


# --------------------------------------------------------------------------- tree


def _graph(store, ids: set[int]):
    """Edges among *ids*: parents[child] = [(dep, func)], kids[dep] = [(child, func)]."""
    parents: dict[int, list] = {i: [] for i in ids}
    kids: dict[int, list] = {i: [] for i in ids}
    if not ids:
        return parents, kids
    q = "SELECT job, dep, type FROM deps WHERE job IN (%s)" % ",".join("?" * len(ids))
    for r in store.db.execute(q, tuple(ids)):
        if r["dep"] in ids:
            parents[r["job"]].append((r["dep"], r["type"]))
            kids[r["dep"]].append((r["job"], r["type"]))
    return parents, kids


def _component(store, start: int) -> set[int]:
    seen, todo = set(), [start]
    while todo:
        j = todo.pop()
        if j in seen:
            continue
        seen.add(j)
        for r in store.db.execute("SELECT dep FROM deps WHERE job=?", (j,)):
            todo.append(r["dep"])
        for r in store.db.execute("SELECT job FROM deps WHERE dep=?", (j,)):
            todo.append(r["job"])
    return seen


def _fit(line: str, width: int | None) -> str:
    """Cut *line* to *width* visible characters (ANSI colour codes don't count), ending in '…'."""
    if not width or len(re.sub(r"\x1b\[[0-9;]*m", "", line)) <= width:
        return line
    out, seen, i = [], 0, 0
    while i < len(line) and seen < width - 1:
        m = re.match(r"\x1b\[[0-9;]*m", line[i:])
        if m:
            out.append(m.group())
            i += len(m.group())
            continue
        out.append(line[i])
        seen += 1
        i += 1
    return "".join(out) + "…" + ("\x1b[0m" if "\x1b[" in line else "")


def render_tree(store, ids: set[int], show_conditions: bool = True, width: int | None = None) -> list[str]:
    rows = {r["id"]: r for r in store.db.execute(
        "SELECT * FROM jobs WHERE id IN (%s)" % ",".join("?" * len(ids)), tuple(ids))} if ids else {}
    parents, kids = _graph(store, ids)
    lookup = _lookup_fn(store)
    roots = sorted(i for i in ids if not parents[i])
    # Each job hangs under one parent only (its latest-submitted dependency); the full
    # condition is printed under it when it has several. Keeps fan-in graphs readable.
    primary = {c: max(p for p, _ in ps) for c, ps in parents.items() if ps}
    printed: set[int] = set()
    out: list[str] = []

    def label(j: int, func: str | None) -> str:
        r = rows[j]
        st = r["state"]
        edge = f"[{func}] " if func and func != "ok" else ""
        name = r["name"] or (r["cmd"] or "")[:40]
        extra = ""
        el = _elapsed(r)
        if el is not None:
            extra = f"  {fmt_duration(el)}"
        shown = paint(st, S.wait_label(st, r["queue"]) or st)
        return f"{edge}{paint(st, SYM.get(st, '?'))} {j} {name}  {shown}{extra}"

    def walk(j: int, prefix: str, last: bool, func: str | None, depth: int):
        conn = "└─ " if last else "├─ "
        if depth == 0:
            conn = ""
        if j in printed:
            out.append(f"{prefix}{conn}↑ {j} {rows[j]['name'] or ''} (shown above)")
            return
        printed.add(j)
        out.append(f"{prefix}{conn}{label(j, func)}")
        child_prefix = prefix + ("" if depth == 0 else ("   " if last else "│  "))
        spec_when = store.spec(j).get("when")
        if show_conditions and spec_when and len(parents[j]) > 1:
            out.append(_fit(f"{child_prefix}   when: {explain_condition(store, j, spec_when, lookup)}",
                            width))
        ch = sorted((c, f) for c, f in kids[j] if primary.get(c) == j)
        for k, (c, f) in enumerate(ch):
            walk(c, child_prefix, k == len(ch) - 1, f, depth + 1)

    for r in roots:
        walk(r, "", True, None, 0)
    for j in sorted(ids - printed):  # cycles cannot happen, but never drop a node silently
        walk(j, "", True, None, 0)
    return out


def cmd_tree(args) -> int:
    from .scheduler import refresh_or_tick

    store = _store(args)
    refresh_or_tick(store)
    try:
        jid = _one(store, args.id, args, anywhere=True)
        spec = store.spec(jid)
    except Exception as e:  # noqa: BLE001
        return die(str(e))
    if spec.get("kind") == "flow":
        st = store.refresh(jid, spec)
        ids = set(store.children(jid))
        print(f"flow {jid} {spec.get('name') or ''}  {paint(st['state'])}  "
              f"({policy.HIDDEN if policy.progress_only() else '; '.join(st['evidence'])})")
    else:
        ids = _component(store, jid)
    width = os.get_terminal_size().columns if sys.stdout.isatty() else None
    for line in render_tree(store, ids, show_conditions=not args.no_conditions, width=width):
        print(line)
    return 0


# --------------------------------------------------------------------------- logs


def cmd_logs(args) -> int:
    from . import policy

    policy.guard_logs()
    store = _store(args)
    try:
        jid = _one(store, args.id, args, anywhere=True)
        spec = store.spec(jid)
    except Exception as e:  # noqa: BLE001
        return die(str(e))
    if spec.get("kind") == "flow":
        return die("a flow has no log of its own; use `nodus tree` and `nodus logs <task id>`")
    extra = spec.get("also_logs") or []
    if args.file is not None:
        pick = [p for i, p in enumerate(extra, 1) if args.file in (str(i), p, os.path.basename(p))]
        if len(pick) != 1:
            listed = "; ".join(f"{i}: {p}" for i, p in enumerate(extra, 1)) or "none (submit --also-log FILE)"
            return die(f"job {jid} has no other log {args.file!r}. Its other logs: {listed}")
        return _print_log(store, jid, spec, pick[0], args, n=None)
    atts = store.attempts(jid)
    if not atts:
        return die(f"job {jid} has not started yet", 1)
    n = args.attempt or atts[-1]
    path = os.path.join(store.attempt_dir(jid, n), "output.log")
    if not args.all:
        rc = _print_log(store, jid, spec, path, args, n)
        if extra and not args.follow and not args.quiet:
            print("nodus: other logs of this job: " + "; ".join(f"--file {i}: {_short_path(p)}"
                                                                for i, p in enumerate(extra, 1)), file=sys.stderr)
        return rc
    rc = 0
    for title, p, att in [("output", path, n)] + [(f"--file {i}", x, None) for i, x in enumerate(extra, 1)]:
        print(f"==> {title}: {_short_path(p)} <==", flush=True)
        rc = max(rc, _print_log(store, jid, spec, p, args, att, follow=False))
    return rc


def _print_log(store, jid: int, spec: dict, path: str, args, n: int | None, follow: bool | None = None) -> int:
    """Print *path* (last args.lines lines, or all), then follow it while the job (attempt *n*, or any
    when None) is active. A file that is not there yet is waited for when following."""
    follow = args.follow if follow is None else follow
    from .jobfiles import GZ, log_path

    if log_path(path).endswith(GZ):  # a packed job's log: finished, read through gzip
        return _print_packed_log(log_path(path), args)
    try:
        f = open(path, "rb")
    except FileNotFoundError:
        if not follow:
            what = f"no log yet for job {jid} attempt {n}" if n else f"{_short_path(path)} does not exist (yet)"
            return die(what, 1)
        try:
            while True:  # a tool's own log appears once the tool starts
                if store.refresh(jid, spec)["state"] not in S.ACTIVE:
                    if os.path.exists(path):
                        f = open(path, "rb")
                        break
                    return die(f"{_short_path(path)} was never written", 1)
                time.sleep(0.5)
                try:
                    f = open(path, "rb")
                    break
                except FileNotFoundError:
                    continue
        except KeyboardInterrupt:
            return 130
    out = sys.stdout.buffer
    with f:
        if args.lines is not None:
            f.seek(0, os.SEEK_END)
            size, block, data = f.tell(), 65536, b""
            pos = size
            while pos > 0 and data.count(b"\n") <= args.lines:
                pos = max(0, pos - block)
                f.seek(pos)
                data = f.read(size - pos)
            lines = data.splitlines(keepends=True)[-args.lines:] if args.lines else []
            out.write(b"".join(lines))
            f.seek(size)
        else:
            while chunk := f.read(1 << 20):
                out.write(chunk)
        out.flush()
        if not follow:
            return 0
        try:
            while True:
                chunk = f.read(1 << 16)
                if chunk:
                    out.write(chunk)
                    out.flush()
                    continue
                st = store.refresh(jid, spec)
                if st["state"] not in S.ACTIVE or (n is not None and st.get("attempt") != n):
                    out.write(f.read())
                    out.flush()
                    return 0
                time.sleep(0.3)
        except KeyboardInterrupt:
            return 130


def _print_packed_log(path: str, args) -> int:
    import collections

    from .jobfiles import open_log

    out = sys.stdout.buffer
    with open_log(path) as f:
        if args.lines is not None:
            out.write(b"".join(collections.deque(f, maxlen=args.lines) if args.lines else []))
        else:
            while chunk := f.read(1 << 20):
                out.write(chunk)
    out.flush()
    return 0


# --------------------------------------------------------------------------- wait / cancel / rerun / resolve


def cmd_wait(args) -> int:
    from .api import exit_code_for, wait

    store = _store(args)
    try:
        ids = _resolve(store, args.ids, args, anywhere=True)
    except Exception as e:  # noqa: BLE001
        return die(str(e))
    if args.tree:
        ids = ids + [j for j in dependents(store, ids) if j not in ids]

    def on_change(j, st):
        if not args.quiet and st["state"] in S.TERMINAL | {S.UNKNOWN}:
            print(f"job {store.label(j)} {paint(st['state'])}", file=sys.stderr)

    try:
        res = wait(ids, store, timeout=args.timeout, on_change=on_change, first=args.any)
    except TimeoutError:
        return die("timed out", 124)
    except KeyboardInterrupt:
        return 130
    if args.json:
        print(json.dumps(policy.redact(res), default=str))
    if args.any:
        ended = [j for j in ids if res[j]["state"] in S.TERMINAL or res[j]["state"] == S.UNKNOWN]
        return exit_code_for(res[min(ended, key=lambda j: res[j].get("ended") or 0)])
    codes = [exit_code_for(res[j]) for j in ids]
    return next((c for c in codes if c != 0), 0)


def cmd_cancel(args) -> int:
    from .api import cancel

    store = _store(args)
    try:
        ids = _resolve(store, args.ids, args)
    except Exception as e:  # noqa: BLE001
        return die(str(e))
    if args.dependents:
        ids = ids + [j for j in waiting_dependents(store, ids) if j not in ids]
    for jid, msg in cancel(ids, store):
        print(f"job {jid}: {msg}")
    return 0


def waiting_dependents(store, ids: list[int]) -> list[int]:
    """Jobs not yet started whose condition names any of *ids*, and theirs, transitively."""
    return dependents(store, ids, waiting_only=True)


def dependents(store, ids: list[int], waiting_only: bool = False) -> list[int]:
    """Jobs whose condition names any of *ids*, and theirs, transitively."""
    seen, todo, out = set(ids), list(ids), []
    q = "SELECT j.id FROM deps d JOIN jobs j ON j.id = d.job WHERE d.dep=?" + (" AND j.state=?" if waiting_only else "")
    while todo:
        j = todo.pop()
        for r in store.db.execute(q, (j, S.WAITING) if waiting_only else (j,)):
            if r["id"] not in seen:
                seen.add(r["id"])
                out.append(r["id"])
                todo.append(r["id"])
    return sorted(out)


def cmd_slots(args) -> int:
    from . import pools as SL
    from .scheduler import refresh_or_tick

    store = _store(args)
    if args.limit is not None:
        n = None if args.limit in ("off", "none", "unlimited") else args.limit
        try:
            SL.set_limit(store, int(n) if n is not None else None, args.project)
        except ValueError as e:
            return die(str(e) if n is None or str(n).isdigit() else f"not a number: {n!r} (or 'off')")
        refresh_or_tick(store)  # a higher limit may admit queued jobs now
    else:
        refresh_or_tick(store)
    rows = SL.summary(store)
    if args.json:
        print(json.dumps(rows))
        return 0
    print(f"{'POOL':<24}{'LIMIT':>8}{'IN USE':>9}{'QUEUED':>9}")
    for r in rows:
        print(f"{r['label']:<24}{r['limit'] if r['limit'] is not None else 'none':>8}{r['used']:>9}{r['queued']:>9}")
    if all(r["limit"] is None for r in rows):
        sys.stdout.flush()
        print("\nno limits: jobs start as soon as their condition holds. Set one with `nodus slots N` "
              "(store-wide) or `nodus slots N -p PROJECT`.", file=sys.stderr)
    return 0


def cmd_resource(args) -> int:
    from . import registry as R
    from . import windows as W
    from .scheduler import refresh_or_tick

    store = _store(args)
    action = args.action or "ls"
    try:
        if action == "add":
            R.define(store, args.name, args.capacity, devices=args.devices, env=args.env,
                     windows=args.window or None, on_close=args.on_close)
        elif action == "window":
            if not args.clear and not args.specs:
                return die("give window specs (e.g. 'MO-FR 14:00-18:00') or --clear")
            R.define(store, args.name, windows=[] if args.clear else args.specs)
        elif action == "rm":
            R.remove(store, args.name)
    except (R.ResourceError, W.WindowError) as e:
        return die(str(e))
    refresh_or_tick(store)
    now = time.time()
    rows = R.summary(store, now)
    if args.json:
        print(json.dumps(rows))
        return 0
    if not rows:
        print("no resources. Define one, e.g.:  nodus resource add gpu --devices 0,1,2,3 --env CUDA_VISIBLE_DEVICES",
              file=sys.stderr)
        return 0
    print(f"{'NAME':<16}{'CAPACITY':>9}{'IN USE':>8}{'QUEUED':>8}  {'NOW':<32}DETAILS")
    for r in rows:
        if not r["windows"]:
            now_s = "available"
        elif r["open"]:
            now_s = f"open until {W.describe(r['change'], now)}" if r["change"] else "open"
        else:
            now_s = f"closed; opens {W.describe(r['change'], now)}"
        det = []
        if r["devices"]:
            det.append(f"devices {','.join(r['devices'])}" + (f" (in use: {','.join(r['held'])})" if r["held"] else ""))
        if r["env"]:
            det.append(f"-> ${r['env']}")
        if r["windows"]:
            det.append("windows: " + "; ".join(r["windows"]) + f" (on close: {r['on_close']})")
        print(f"{r['name']:<16}{r['capacity']:>9}{r['used']:>8}{r['queued']:>8}  {now_s:<30}  {'  '.join(det)}")
    print("\nresources belong to your store: IN USE and QUEUED count your own jobs only, not other users'")
    return 0


def cmd_progress(args) -> int:
    """Report progress: from inside a job ($NODUS_PROGRESS), or for a job given with --job."""
    from . import milestones as MS

    path = None
    if args.job:
        store = _store(args)
        try:
            jid = _one(store, args.job)
        except Exception as e:  # noqa: BLE001
            return die(str(e))
        atts = store.attempts(jid)
        if not atts:
            return die(f"job {jid} has not started")
        path = os.path.join(store.attempt_dir(jid, atts[-1]), MS.FILE)
    elif not os.environ.get(MS.ENV):
        return die("not inside a nodus job ($NODUS_PROGRESS is not set); use --job JOB to report for one")
    if (args.check is None) != (args.result is None):
        return die("--check NAME and --result RESULT go together (nodus progress --check case1 --result pass)")
    kinds = []
    if args.state is not None:
        if not args.state.strip():
            return die("--state needs a name")
        kinds.append({"state": args.state.strip()})
    if args.cycle is not None:
        if args.cycle is True:
            kinds.append({"cycle": 1})
        else:
            try:
                n = int(args.cycle)
            except ValueError:
                return die(f"--cycle takes nothing (one more) or a whole count, not {args.cycle!r}")
            if n < 0:
                return die("--cycle: a count cannot be negative")
            kinds.append({"cycles": n})
    for g in args.gauge:
        name, sep, val = g.partition("=")
        try:
            v = float(val)
        except ValueError:
            v = None
        if not sep or not name.strip() or v is None or v != v:
            return die(f"--gauge takes NAME=VALUE (queue=42), not {g!r}")
        kinds.append({"gauge": name.strip(), "value": v})
    from . import metrics as MT

    for spec_text in args.metric_spec:
        try:
            name, spec = MT.parse_spec(spec_text)
        except MT.SpecError as e:
            return die(f"--metric-spec: {e}")
        kinds.append({"metric_spec": name, **{k: v for k, v in spec.items() if v is not None}})
    for mv in args.metric:
        name, sep, val = mv.partition("=")
        try:
            v = float(val)
        except ValueError:
            v = None
        if not sep or not name.strip() or " " in name.strip() or v is None or v != v:
            return die(f"--metric takes NAME=VALUE (loss=0.231), not {mv!r}")
        kinds.append({"metric": name.strip(), "value": v})
    if args.beat:
        kinds.append({"beat": 1})
    if args.primary is not None:
        if not args.primary.strip():
            return die("--primary needs a name: progress, state, cycles or a gauge's name")
        kinds.append({"primary": args.primary.strip()})
    if args.check is not None:
        if args.value is not None or args.step or args.steps or kinds:
            return die("a check is reported on its own: --check NAME --result RESULT [-m MESSAGE]")
        MS.write(path, {"check": args.check, "result": args.result, "message": args.message})
        MS.notify(path)
        return 0
    if kinds:
        MS.write_many(path, kinds)
        if args.state is not None or args.metric or args.metric_spec:
            MS.notify(path)
        if args.value is None and not args.step and not args.message and not args.steps and not args.parallel:
            return 0
    if args.steps:
        MS.write(path, {"steps": args.steps, **({"parallel": True} if args.parallel else {})})
    elif args.parallel:
        MS.write(path, {"parallel": True})
    if args.value is not None:
        ev = MS.parse_line(args.value)
        if ev is None or "step" in ev:
            return die(f"bad progress {args.value!r}: use 0.42, 42% or 3/10 (and --step NAME for a milestone)")
        ev.update({"step": args.step, "message": args.message})
        MS.write(path, ev)
    elif args.step or args.message:
        MS.write(path, {"step": args.step, "message": args.message})
    elif not args.steps and not kinds and not args.parallel:
        return die("give a value (0.42, 42%, 3/10), --step, --message, --steps, --state, --cycle, --gauge, "
                   "--metric or --beat")
    return 0


def _short_path(p: str | None) -> str:
    home = os.path.expanduser("~")
    return "~" + p[len(home):] if p and (p == home or p.startswith(home + "/")) else (p or "?")


def cmd_adopt(args) -> int:
    """Adopt a running process as a job, or list the processes that could be adopted."""
    from . import adoption as A
    from .jobspec import SubmitError

    store = _store(args)
    if args.scan is not None:
        if args.pid is not None:
            return die("give a PID to adopt, or --scan to list candidates, not both")
        try:
            procs = A.scan(store, args.scan or None, everything=args.all)
        except re.error as e:
            return die(f"--scan: bad pattern: {e}")
        if args.json:
            keys = ("pid", "ppid", "depth", "started_at", "cpu_s", "cwd", "argv", "waiting") + \
                (() if args.no_log else ("stdout", "stderr"))
            print(json.dumps(policy.redact([{k: p.get(k) for k in keys} for p in procs]), indent=1))
            return 0
        if not procs:
            print("nothing to adopt: no unmanaged background processes" + ("" if args.all else " (--all shows every process)"))
            return 0
        now = time.time()
        print(f"{'PID':<12} {'AGE':>7} {'CPU':>7}  COMMAND")
        for p in procs:
            pid = "  " * p["depth"] + str(p["pid"])
            cmd = policy.HIDDEN if policy.progress_only() else " ".join(p["argv"])
            note = "  [waiting: a script that only waits]" if p["waiting"] else ""
            print(f"{pid:<12} {fmt_duration(now - p['started_at']):>7} {fmt_duration(p['cpu_s']):>7}  "
                  f"{cmd[:110]}{' …' if len(cmd) > 110 else ''}{note}")
            if not policy.progress_only() and (p["depth"] == 0 or p["cwd"] != procs[0]["cwd"]):
                extra = f"in {_short_path(p['cwd'])}"
                logs = [] if args.no_log else A.logs_of(p)
                if logs:
                    extra += " · log " + _short_path(logs[0])
                print(f"{'':<12} {'':>7} {'':>7}  \033[2m{extra}\033[0m" if _use_color() else f"{'':<29}{extra}")
        print("\nadopt with: nodus adopt PID -n NAME [--completion-file FILE] [--progress-from tqdm] [--no-log]")
        return 0
    if args.pid is None:
        return die("give the PID of a running process to observe (nodus adopt --scan lists candidates)")
    try:
        job = _one(store, args.job) if args.job else None
        progress = A.check_progress(args.progress_from, args.progress_regex, args.progress_file,
                                    args.progress_format, args.progress_map)
        completion = A.check_completion(args.completion_file, args.completion_map)
        res = A.adopt(store, args.pid, job=job, external_id=args.external_id, external_attempt=args.external_attempt,
                      project=args.project, scope=args.scope, name=args.name, tags=args.tag, completion=completion,
                      log=args.log, progress=progress, tier=args.tier, dry_run=args.dry_run, no_log=args.no_log,
                      blind=args.blind, sample_every=args.sample_every)
    except (A.AdoptError, SubmitError, C.ConditionError, ValueError, RuntimeError) as e:
        return die(str(e))
    if args.dry_run:
        sp, a = res["spec"], res["attempt"]
        if args.json:
            print(json.dumps(res, indent=1, default=str))
            return 0
        where = (f"as {store.path(sp['project'], sp['scope'], sp['name'] or str(a['pid']))}" if res["new_job"]
                 else f"as the next attempt of {store.ref_of(sp['id'])}")
        print(f"would observe {a['pid']} {where}\n"
              + (f"  observed: {res['setting']}\n" if res.get("setting") else "")
              + ("  command, directory: not recorded (--blind)\n" if a.get("blind")
                 else f"  command: {' '.join(a['argv'])}\n  in: {a['cwd']}\n")
              + f"  identity: host {a['hostname']}, boot {a['boot_id'][:8]}, pid {a['pid']}, start {a['starttime']}\n"
              + (f"  external: id {sp.get('external_id')}, attempt {a['external_attempt']}\n"
                 if sp.get("external_id") or a["external_attempt"] else "")
              + ("  log: not recorded (--no-log): nodus does not look for, link or read its output\n" if a.get("no_log")
                 else f"  log: {a['log'] or 'none found (stdout is ' + str(a['output']) + ')'}\n")
              + "  outcome from: " + (f"completion record {a['completion']['path']}" if a.get("completion")
                                     else "nothing: when it ends, only the observation ends (unknown)") + "\n"
              f"  progress: {(a['progress'] or {}).get('kind') or 'none'}")
        return 0
    jid = res
    st = store.refresh(jid)
    if args.json:
        print(json.dumps({"id": jid, "ref": store.ref_of(jid), "state": st["state"], "attempt": st["attempt"]}))
        return 0
    print(f"observing {args.pid} as {store.ref_of(jid)} (job {jid}, attempt {st['attempt']}) {paint(st['state'])}")
    if not (store.spec(jid).get("observe") or {}).get("completion"):
        print("  no --completion-file: when it ends, nodus records only that the observation ended; record the "
              "outcome with `nodus resolve`")
    print(f"  never signalled, scheduled or retried by nodus. Stop observing (the process is not touched): "
          f"nodus unobserve {jid}")
    return 0


def cmd_observations(args) -> int:
    from . import adoption as A

    store = _store(args)
    rows = A.observations(store, project=args.project, active=args.active)
    if args.json:
        print(json.dumps(policy.redact(rows), indent=1, default=str))
        return 0
    if not rows:
        print("no observed jobs" + (" being watched" if args.active else ""))
        return 0
    print(f"{'JOB':<6} {'REF':<28} {'ATT':>3} {'PID':>8} {'PROCESS':<8} {'EXTERNAL':<16} {'STATE':<20} OUTCOME")
    for o in rows:
        a = o["attempts"][-1] if o["attempts"] else {}
        ext = "/".join(x for x in (o.get("external_id"), a.get("external_attempt")) if x) or "-"
        print(f"{o['job']:<6} {o['ref'][:28]:<28} {a.get('attempt', '-'):>3} {a.get('pid') or '-':>8} "
              f"{('alive' if a.get('process_alive') else 'gone'):<8} {ext[:16]:<16} {o['state']:<20} "
              f"{a.get('outcome') or ('being watched' if a.get('watched') else '-')}")
    return 0


def cmd_blinded(args) -> int:
    from . import blinded
    from .store import default_home

    home = os.path.abspath(os.path.expanduser(args.home)) if args.home else default_home()
    rows = blinded.view(home, project=args.project)
    if args.json:
        print(json.dumps(rows, indent=1))
    else:
        print(blinded.render(rows, time.time()))
    return 0


def cmd_notify(args) -> int:
    from . import events

    store = _store(args)
    if args.action in ("on", "off"):
        cfg = events.configure(store.home, enabled=args.action == "on", blinded_add=args.blinded or (),
                               blinded_remove=args.unblind or ())
        print(f"local notifications {'on' if cfg['enabled'] else 'off'}"
              + (f"; blinded projects: {', '.join(cfg['blinded_projects'])}" if cfg["blinded_projects"] else ""))
        return 0
    if args.action == "ack":
        if not args.ids:
            return die("give event ids (or unique prefixes) to acknowledge")
        from .api import acknowledge

        bad = 0
        for eid, msg in acknowledge(args.ids, store):
            print(f"{eid}: {msg}")
            bad += msg.startswith(("no such", "ambiguous"))
        return 1 if bad else 0
    if args.action == "status":
        cfg = events.config(store.home)
        n = len(events.list_events(store.home))
        print(f"local notifications {'on' if cfg.get('enabled') else 'off'}; {n} unacknowledged"
              + (f"; blinded projects: {', '.join(cfg['blinded_projects'])}" if cfg.get("blinded_projects") else ""))
        return 0
    rows = events.list_events(store.home, unacknowledged=not args.all)
    if args.json:
        print(json.dumps(policy.redact(rows), indent=1))
        return 0
    if not rows:
        print("no unacknowledged notifications" if not args.all else "no notifications")
        return 0
    for e in rows:
        who = e.get("opaque") or ""
        if e.get("job") is not None:  # not blinded: the job's name (watcher events carry only ids)
            try:
                who = store.ref_of(e["job"])
            except Exception:  # noqa: BLE001  (a job removed since)
                who = e.get("ref") or who
        print(f"{e['id'][:12]}  {fmt_time(e['t'])}  {e.get('kind'):<20} {who}"
              + (f" attempt {e['attempt']}" if e.get("attempt") else "") + ("  (acknowledged)" if e.get("acknowledged") else ""))
    return 0


def cmd_unobserve(args) -> int:
    from .api import unobserve

    store = _store(args)
    try:
        ids = _resolve(store, args.ids, args)
    except Exception as e:  # noqa: BLE001
        return die(str(e))
    for jid, msg in unobserve(ids, store):
        print(f"{store.label(jid)}: {msg}")
    return 0


def cmd_priority(args) -> int:
    from .api import set_priority

    store = _store(args)
    try:
        ids = _resolve(store, args.ids, args)
        res = set_priority(ids, args.priority, store)
    except Exception as e:  # noqa: BLE001
        return die(str(e))
    for jid, msg in res:
        print(f"job {store.label(jid)}: {msg}")
    return 0


def cmd_archive(args) -> int:
    from . import archiving as AR
    from .api import archive

    store = _store(args)
    if args.pack_due:  # the detached pass the hourly archiving starts
        AR.pack_due(store)
        return 0
    if args.pack_after is not None:
        try:
            secs = None if args.pack_after.strip().lower() in ("off", "never", "none") else _duration(args.pack_after)
            AR.set_pack_after(store, secs)
        except (ValueError, argparse.ArgumentTypeError) as e:
            return die(f"--pack-after takes a duration (30d) or off: {e}")
        print("packing archived jobs: " + ("off" if secs is None else f"{AR.fmt(secs)} after archiving"))
        if not args.pack and not args.ids:
            return 0
    if args.pack or args.unpack:
        return _archive_pack(store, args, AR)
    if args.auto is not None:
        if args.auto:
            try:
                AR.set_policy(store, AR.parse_policy(args.auto))
            except ValueError as e:
                return die(str(e))
        cur = AR.policy(store)
        done = AR.apply(store, force=True) if args.now else []
        if args.json:
            print(json.dumps({"after": cur, "archived": done, "pack_after": AR.pack_after(store)}))
            return 0
        if cur is None:
            print("automatic archiving: off")
        else:
            print("automatic archiving: " + ", ".join(f"{k} after {AR.fmt(cur[k])}" for k in AR.KINDS if k in cur))
        pa = AR.pack_after(store)
        print("packing archived jobs: " + ("off (nodus archive --pack-after 30d)" if pa is None
                                           else f"{AR.fmt(pa)} after archiving"))
        if args.now:
            print(f"archived {len(done)} job(s) now")
        return 0
    if not args.ids:
        return die("nodus archive JOB... (or --auto [POLICY])")
    try:
        ids = _resolve(store, args.ids, args)
    except Exception as e:  # noqa: BLE001
        return die(str(e))
    for jid, msg in archive(ids, store, undo=args.undo):
        print(f"job {store.label(jid)}: {msg}")
    return 0


def _archive_pack(store, args, AR) -> int:
    """nodus archive --pack [JOB...] / --unpack JOB...: every archived job when none is named."""
    from . import monitor as M
    from . import policy

    policy.guard("packing jobs")
    if args.ids:
        try:
            ids = _resolve(store, args.ids, args)
        except Exception as e:  # noqa: BLE001
            return die(str(e))
    elif args.unpack:
        return die("nodus archive --unpack JOB...")
    else:
        ids = [r["id"] for r in store.db.execute("SELECT id FROM jobs WHERE parent IS NULL AND archived=1 ORDER BY id")]
    out, rc = [], 0
    files = [0, 0]
    size = [0, 0]
    for jid in ids:
        if args.unpack:
            done = store.unpack(jid)
            for k in [r["id"] for r in store.db.execute("SELECT id FROM jobs WHERE parent=?", (jid,))]:
                done = store.unpack(k) or done
            out.append({"id": jid, "result": "unpacked" if done else "not packed"})
            continue
        if AR.is_packed(store, jid):
            out.append({"id": jid, "result": "already packed"})
            continue
        try:
            r = AR.pack_one(store, jid)
        except ValueError as e:
            out.append({"id": jid, "result": f"not packed: {e}"})
            rc = 1 if args.ids else rc
            continue
        except OSError as e:
            out.append({"id": jid, "result": f"not packed: {e}"})
            rc = 1
            continue
        files = [files[0] + r["files"][0], files[1] + r["files"][1]]
        size = [size[0] + r["bytes"][0], size[1] + r["bytes"][1]]
        out.append({"id": jid, "result": "packed", "files": list(r["files"]), "bytes": list(r["bytes"])})
    if args.json:
        print(json.dumps({"jobs": out, "files": files, "bytes": size}))
        return rc
    for o in out:
        if args.ids or o["result"] != "already packed":
            print(f"job {store.label(o['id'])}: {o['result']}")
    if not args.unpack:
        n = sum(o["result"] == "packed" for o in out)
        print(f"packed {n} job(s): {files[0]} files -> {files[1]}, "
              f"{M.fmt_bytes(size[0])} -> {M.fmt_bytes(size[1])} on disk")
    return rc


def _warn_rerun_env(store, jid: int) -> None:
    """A rerun runs in the requester's environment. Say so when the active software environment
    (virtualenv, conda, environment modules) is not the submission's."""
    from .provenance import env_differences

    diffs = env_differences(store.spec(jid), dict(os.environ))
    if diffs:
        print(f"warning: job {jid} reruns in this shell's environment, not the submission's:", file=sys.stderr)
        for d in diffs:
            print(f"  {d}", file=sys.stderr)
        print("  activate the same environment and rerun, or let the job activate it itself", file=sys.stderr)


def cmd_rerun(args) -> int:
    from .api import exit_code_for, rerun, wait

    store = _store(args)
    try:
        jid = _one(store, args.id, args)
        st = rerun(jid, store, ignore_condition=args.ignore_condition)
        _warn_rerun_env(store, jid)
    except Exception as e:  # noqa: BLE001
        return die(str(e))
    if st["state"] == S.WAITING:
        q = store.db.execute("SELECT queue FROM jobs WHERE id=?", (jid,)).fetchone()
        print(f"job {jid}: rerun requested, waiting" + (f" ({q['queue']})" if q and q["queue"] else ""), file=sys.stderr)
    else:
        print(f"job {jid} attempt {st['attempt']} {st['state']}", file=sys.stderr)
    if args.wait:
        return exit_code_for(wait([jid], store)[jid])
    return 0


def cmd_resolve(args) -> int:
    from .api import resolve

    try:
        store = _store(args)
        st = resolve(_one(store, args.id, args), args.as_state, args.note or "", store)
    except Exception as e:  # noqa: BLE001
        return die(str(e))
    print(f"job {args.id} resolved as {paint(st['state'])} (recorded: {st.get('recorded_state')})")
    return 0


# --------------------------------------------------------------------------- stats


def _hours(sec: float | None) -> str:
    if sec is None:
        return "-"
    if sec >= 3600:
        return f"{sec / 3600:.2f} h"
    if sec >= 60:
        return f"{sec / 60:.1f} min"
    return f"{sec:.2f} s"


def cmd_stats(args) -> int:
    """Usage per group of tasks (flows are counted through their tasks, never twice).
    cpu/wall *_hours count every attempt; *_hours_latest only each job's latest attempt."""
    from .scheduler import refresh_or_tick

    store = _store(args)
    refresh_or_tick(store)
    if args.hist:
        from . import histograms as HG

        try:
            rep = HG.report(store, args.hist, by=args.by, project=args.project,
                            since=HG.since_seconds(args.since), bins=args.bins)
        except ValueError as e:
            return die(str(e))
        if args.json:
            print(json.dumps(rep))
        else:
            print(HG.render(rep, color=_use_color()))
        return 0
    if args.by == "all":
        return die("--by all goes with --hist")
    key = {"project": "jobs.project", "state": "jobs.state", "name": "jobs.name", "flow": "jobs.parent",
           "day": "date(jobs.created, 'unixepoch', 'localtime')"}.get(args.by)
    where, params = "jobs.kind='task'", [time.time(), time.time()]
    if args.project:
        where += " AND jobs.project=?"
        params.append(args.project.removeprefix("@"))
    if args.since:
        from .util import parse_duration
        where += " AND jobs.created >= ?"
        params.append(time.time() - parse_duration(args.since))
    cols = ("COUNT(*) n, SUM(jobs.state='succeeded') ok,"
            " SUM(jobs.state IN ('failed','failed_to_start','timed_out','lost','dependency_failed')) bad,"
            " SUM(jobs.cpu_s) cpu_latest, SUM(CASE WHEN jobs.started IS NOT NULL THEN"
            " COALESCE(jobs.ended, ?) - jobs.started END) wall_latest,"
            " SUM(a.k) k, SUM(a.cpu) cpu, SUM(a.wall) wall")
    per_attempt = ("LEFT JOIN (SELECT job, COUNT(*) k, SUM(cpu_s) cpu, SUM(COALESCE(wall_s, CASE WHEN started"
                   " IS NOT NULL THEN COALESCE(ended, ?) - started END)) wall FROM attempts GROUP BY job) a"
                   " ON a.job = jobs.id")
    if args.by == "tag":
        rows = store.db.execute(f"SELECT t.value AS k_, {cols} FROM jobs {per_attempt}, json_each(jobs.tags) t"
                                f" WHERE {where} GROUP BY k_ ORDER BY k_", params).fetchall()
    else:
        rows = store.db.execute(f"SELECT {key} AS k_, {cols} FROM jobs {per_attempt} WHERE {where}"
                                f" GROUP BY k_ ORDER BY k_", params).fetchall()

    def label(k):
        if args.by != "flow":
            return k
        return "(not in a flow)" if k is None else store.ref_of(int(k))

    data = [{"key": label(r["k_"]), "jobs": r["n"], "attempts": r["k"] or 0, "succeeded": r["ok"] or 0,
             "failed": r["bad"] or 0,
             "cpu_hours": round((r["cpu"] or 0) / 3600, 4), "cpu_hours_latest": round((r["cpu_latest"] or 0) / 3600, 4),
             "wall_hours": round((r["wall"] or 0) / 3600, 4),
             "wall_hours_latest": round((r["wall_latest"] or 0) / 3600, 4)} for r in rows]
    if args.json:
        print(json.dumps(data))
        return 0
    head = (args.by.upper(), "JOBS", "ATTEMPTS", "OK", "FAILED", "CPU-H", "(LATEST)", "WALL-H", "(LATEST)")
    table = [(str(d["key"]), str(d["jobs"]), str(d["attempts"]), str(d["succeeded"]), str(d["failed"]),
              f"{d['cpu_hours']:.3f}", f"{d['cpu_hours_latest']:.3f}", f"{d['wall_hours']:.3f}",
              f"{d['wall_hours_latest']:.3f}") for d in data]
    widths = [max(len(head[i]), *(len(t[i]) for t in table)) if table else len(head[i]) for i in range(len(head))]
    print("  ".join(h.ljust(w) for h, w in zip(head, widths)))
    for t in table:
        print("  ".join(c.ljust(w) for c, w in zip(t, widths)))
    print("CPU-H and WALL-H count every attempt; (LATEST) only each job's latest one. Flows count through their tasks.",
          file=sys.stderr)
    return 0


# --------------------------------------------------------------------------- doctor / tick / reindex


def cmd_paths(args) -> int:
    from ._paths import paths

    p = paths()
    if args.what:
        v = p.get(args.what)
        if not v:
            print(f"nodus: this installation has no {args.what} file", file=sys.stderr)
            return 1
        print(v)
        return 0
    if args.json:
        print(json.dumps(p, indent=1))
        return 0
    for k in ("python", "package", "man", "tldr", "skills", "store"):
        print(f"{k:8} {p[k] or '(not installed)'}")
    if p["skill_names"]:
        print(f"{'':8} skills: {', '.join(p['skill_names'])}")
    return 0


def cmd_doctor(args) -> int:
    from . import _platform
    from .doctor import facts, report

    why = _platform.problem()
    if why:  # say why, without creating a store
        print(json.dumps({"supported": False, "problem": why}, indent=1) if args.json else f"[FAIL] {why}")
        return 2
    f = facts(_store(args))
    if args.json:
        print(json.dumps(f, indent=1))
        return 0
    lines, status = report(f)
    print("\n".join(lines))
    return status


def cmd_watch(args) -> int:
    from . import tui

    return tui.run(_store(args), project=args.project, interval=args.interval, active_only=args.active,
                   bell=args.bell)


def cmd_project(args) -> int:
    from . import projects as P

    store = _store(args)
    if args.action == "set":
        if not args.name or not args.observe:
            return die("nodus project set PROJECT --observe {normal,no-log,blind} [--note TEXT]")
        try:
            cur = P.set_observe(store, args.name, args.observe, args.note)
        except (ValueError, RuntimeError) as e:
            return die(str(e))
        if args.json:
            print(json.dumps({"project": args.name.removeprefix("@"), **cur}))
            return 0
        print(f"project {args.name.removeprefix('@')}: adopt observes {cur['observe']} by default"
              + ("" if cur["observe"] == "normal" else
                 " (at least: a stricter flag still works; nothing on the command line weakens it)"))
        if cur["observe"] != "normal":
            print("  nodus 0.2.0a4 and earlier ignore this setting: upgrade every nodus that writes to this store",
                  file=sys.stderr)
        return 0
    rows = P.settings(store)
    if args.action == "show":
        if not args.name:
            return die("nodus project show PROJECT")
        name = args.name.removeprefix("@")
        cur = rows.get(name) or {"observe": "normal", "history": []}
        if args.json:
            print(json.dumps({"project": name, **cur}))
            return 0
        print(f"project {name}\n  observe    {cur.get('observe', 'normal')}" + ("" if rows.get(name) else " (default)"))
        for h in cur.get("history") or []:
            print(f"  {fmt_time(h['at'])}  set to {h['observe']}" + (f": {h['note']}" if h.get("note") else ""))
        return 0
    if args.json:
        print(json.dumps(rows))
        return 0
    if not rows:
        print("no project settings (every project: observe normal)", file=sys.stderr)
        return 0
    for name, cur in sorted(rows.items()):
        print(f"{name:<24} observe {cur.get('observe', 'normal'):<8} since {fmt_time(cur.get('set_at'))}")
    return 0


def cmd_tick(args) -> int:
    from .scheduler import tick
    from .store import default_home

    home = os.path.abspath(os.path.expanduser(args.home)) if args.home else default_home()
    if not os.path.exists(os.path.join(home, "store.json")):
        return 0  # a scheduled tick for a store that no longer exists: never recreate it
    res = tick(_store(args))
    if not args.quiet and (res["launched"] or res["ruled_out"]):
        print(f"launched {res['launched']} ruled out {res['ruled_out']}")
    return 0


def cmd_reindex(args) -> int:
    n = _store(args).reindex()
    print(f"reindexed {n} jobs")
    return 0


# --------------------------------------------------------------------------- parser


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="nodus",
        description="Project-oriented job manager and process monitor for shared Linux servers.",
        epilog="Run `nodus <command> -h` for details. Docs: https://github.com/manuelblancovalentin/nodus",
    )
    p.add_argument("--version", action="version", version=f"nodus {__version__}")
    p.add_argument("--home", help="store directory (default: $NODUS_HOME or ~/.local/state/nodus)")
    p.add_argument("--read-only", action="store_true",
                   help="inspect only: nothing is admitted, launched, stopped or changed ($NODUS_READ_ONLY=1)")
    p.add_argument("--no-logs", action="store_true",
                   help="never open a job's output, e.g. for blinded experiments ($NODUS_NO_LOGS=1)")
    p.add_argument("--progress-only", action="store_true",
                   help="read-only and no logs, and progress messages hidden: bars and counts only "
                        "($NODUS_PROGRESS_ONLY=1)")
    sub = p.add_subparsers(dest="cmd", metavar="COMMAND")

    def submit_parser(name, help_, wait_default):
        sp = sub.add_parser(name, help=help_, description=help_ + (
            "\n\nWith no command, a flow (TOML or JSON) is read from stdin:  nodus submit < flow.toml"
            "\n\nConditions (--when) combine ok(JOB), failed(JOB), done(JOB), started(JOB), cancelled(JOB),"
            " after(\"HH:MM\"), before(...), delay(COND, \"5m\"), check(JOB, \"name\"), state(JOB, \"name\"),"
            " stalled(JOB), plateau(JOB, \"metric\"), metric(JOB, \"metric\") < X, exists(\"/abs/path\"),"
            " with &&, ||, ^ (xor), ! and parentheses. JOB is an id (12), a name (prep),"
            " scope/name, flow/task, flow/task:0 or @project/scope/name; names mean the latest such job."), formatter_class=argparse.RawDescriptionHelpFormatter)
        sp.add_argument("-p", "--project", help="project (default: $NODUS_PROJECT, git repo name, or 'default')")
        sp.add_argument("-n", "--name", help="job name")
        sp.add_argument("-s", "--scope", help="namespace inside the project, e.g. sweep or sweep/lr "
                        "(job is then @vision/sweep/NAME); bare names in conditions look here first")
        sp.add_argument("-t", "--tag", action="append", default=[], help="tag (repeatable)")
        sp.add_argument("--when", action="append", default=[], metavar="COND",
                        help="launch condition, e.g. 'ok(12) && (failed(13) || done(14))' (repeatable: ANDed)")
        sp.add_argument("--after", action="append", default=[], metavar="JOB", help="start after JOB succeeds (= ok(JOB)); JOB is an id, name, scope/name, flow/task or @project/name")
        sp.add_argument("--after-any", action="append", default=[], metavar="JOB", help="start after JOB ends either way")
        sp.add_argument("--after-fail", action="append", default=[], metavar="JOB", help="start only if JOB fails")
        sp.add_argument("--shell", action="store_true", help="run the command line through /bin/sh -c")
        sp.add_argument("--time-limit", metavar="DUR", help="stop the job after DUR (90s, 15m, 2h, 1d)")
        sp.add_argument("--grace", type=_duration, default=30.0, metavar="DUR", help="time between SIGTERM and SIGKILL (default 30s; 90, 2m)")
        sp.add_argument("--tier", choices=["auto", "systemd", "detached"], help="isolation tier (default: auto)")
        sp.add_argument("--allow-daemons", action="store_true", help="do not kill processes the job leaves behind")
        sp.add_argument("--cwd", help="working directory (default: current)")
        sp.add_argument("--cpu-limit", metavar="DUR",
                        help="stop the job once its whole process tree has used DUR of CPU time (40h, 2 days, "
                             "90min, 1-12:00:00); ends timed_out")
        sp.add_argument("--memory-max", metavar="SIZE",
                        help="memory limit for the whole tree (8G, 512M, 1.5T, 50%%; binary units); the kernel "
                             "enforces it, so the job ends failed if it goes over. systemd tier only")
        sp.add_argument("--cpus", metavar="N",
                        help="at most N CPUs' worth of CPU time at any moment, for the whole tree (12, 0.5; up to the "
                             "CPUs you may use). systemd tier only")
        sp.add_argument("--pin-cpus", metavar="LIST",
                        help="run the job and everything it starts only on these CPUs (0-7, 0,2,4-7, all)")
        sp.add_argument("--stall-after", metavar="DUR",
                        help="show the job as stalled once it has been running DUR without a progress line of any "
                             "kind (nodus progress --beat, or any other report); display and stalled(JOB) only, "
                             "it never stops the job")
        sp.add_argument("--primary", metavar="NAME",
                        help="what compact views show of the job's progress: progress, state, cycles, a gauge or a metric")
        sp.add_argument("--metric-spec", action="append", default=[], metavar="SPEC",
                        help="declare how to read a metric the job reports: NAME:min|max[,target=X][,plateau=R/N]"
                             "[,smooth=W] (repeatable); the job's own spec, if it sends one, wins")
        sp.add_argument("--also-log", action="append", default=[], metavar="FILE",
                        help="another file the job writes its output to (a tool's own log; may not exist yet); "
                             "`nodus logs JOB --file 1` reads it. Repeatable")
        sp.add_argument("--strict", action="store_true",
                        help="refuse, rather than warn, when the program, script or --cwd does not exist yet")
        sp.add_argument("--max-parallel", type=int, help="flows: at most N tasks running at once")
        sp.add_argument("-P", "--priority", type=int, metavar="N",
                        help="admission order when slots are limited: higher first (default 0; flows: every task)")
        sp.add_argument("--on-end", metavar="CMD",
                        help="when this job ends, however it ends, run CMD (a shell command) as a job of its own, "
                             "once; it gets $NODUS_ENDED_JOB and takes no slot (e.g. notify-send, touch a file)")
        sp.add_argument("--slots", type=int, default=1, metavar="N",
                        help="slots this job takes from its pools while running (default 1; 0: never waits for one)")
        sp.add_argument("--needs", action="append", default=[], metavar="RES[=N]",
                        help="named resources the job needs, e.g. gpu=2 or vivado (repeatable; see `nodus resource`)")
        sp.add_argument("--within-window", action="store_true",
                        help="start only if --time-limit fits before the needed resource's window closes")
        sp.add_argument("--wait", action="store_true", default=wait_default, help="wait and exit with the job's exit code")
        sp.add_argument("--json", action="store_true", help="machine-readable output")
        sp.add_argument("-q", "--quiet", action="store_true")
        sp.add_argument("command", nargs=argparse.REMAINDER, help="command and arguments (use -- before it)")
        sp.set_defaults(func=cmd_submit)

    submit_parser("submit", "submit a command or a flow; prints the job id", False)
    submit_parser("run", "submit a command and wait for it (exit code is the job's)", True)

    sp = sub.add_parser("ls", help="list jobs")
    sp.add_argument("-p", "--project")
    sp.add_argument("-s", "--state", help="comma-separated states, or 'active'")
    sp.add_argument("-t", "--tag")
    sp.add_argument("--scope", help="only this scope and the scopes inside it")
    sp.add_argument("-a", "--all", action="store_true", help="include tasks of flows")
    sp.add_argument("--archived", action="store_true", help="include archived jobs")
    sp.add_argument("-n", "--limit", type=int, default=50)
    sp.add_argument("--json", action="store_true")
    sp.set_defaults(func=cmd_ls)

    sp = sub.add_parser("show", help="details, evidence and provenance of a job")
    sp.add_argument("id", metavar="JOB", help="id, name, scope/name, flow/task, @project/name")
    sp.add_argument("--json", action="store_true")
    _ref_opts(sp)
    sp.set_defaults(func=cmd_show)

    sp = sub.add_parser("tree", help="dependency graph of a flow, or of the jobs connected to a job")
    sp.add_argument("id", metavar="JOB", help="id, name, scope/name, flow/task, @project/name")
    sp.add_argument("--no-conditions", action="store_true", help="do not print multi-dependency conditions")
    _ref_opts(sp)
    sp.set_defaults(func=cmd_tree)

    sp = sub.add_parser("logs", help="print (or follow) a job's output")
    sp.add_argument("id", metavar="JOB", help="id, name, scope/name, flow/task, @project/name")
    sp.add_argument("-f", "--follow", action="store_true")
    sp.add_argument("-n", "--lines", type=int, metavar="N", help="only the last N lines")
    sp.add_argument("--attempt", type=int)
    sp.add_argument("--file", metavar="N", help="another log of the job (submit --also-log): its number, name or path")
    sp.add_argument("--all", action="store_true", help="the output, then each other log, with a header for each")
    sp.add_argument("-q", "--quiet", action="store_true", help="don't mention the job's other logs")
    _ref_opts(sp)
    sp.set_defaults(func=cmd_logs)

    sp = sub.add_parser("wait", help="wait for jobs; exit code of the first that did not succeed")
    sp.add_argument("ids", nargs="+", metavar="JOB")
    sp.add_argument("--timeout", type=_duration, metavar="DUR", help="give up after DUR (90, 90s, 15m, 2h; a bare number is seconds)")
    sp.add_argument("--json", action="store_true")
    sp.add_argument("-q", "--quiet", action="store_true")
    sp.add_argument("--tree", action="store_true",
                    help="also wait for every job whose condition names these jobs, transitively (the whole "
                         "chain started from them)")
    sp.add_argument("--any", action="store_true", help="return as soon as one of them ends (its exit code)")
    _ref_opts(sp)
    sp.set_defaults(func=cmd_wait)

    sp = sub.add_parser("cancel", help="cancel jobs or flows (whole process tree)")
    sp.add_argument("ids", nargs="+", metavar="JOB")
    sp.add_argument("--dependents", action="store_true",
                    help="also cancel every job not yet started whose condition names these jobs (transitively)")
    _ref_opts(sp)
    sp.set_defaults(func=cmd_cancel)

    sp = sub.add_parser("slots", help="show or set how many jobs may run at once (store-wide or per project)",
                        description="Show slot pools, or set a limit: `nodus slots 14` (store-wide), "
                                    "`nodus slots 4 -p vision` (one project), `nodus slots off [-p P]` (remove). "
                                    "Each running job takes its --slots (default 1) from every pool that applies "
                                    "to it. Limits only gate admission: running jobs are never stopped.")
    sp.add_argument("limit", nargs="?", help="new limit (a number, or 'off')")
    sp.add_argument("-p", "--project", help="the project's pool instead of the store-wide one")
    sp.add_argument("--json", action="store_true")
    sp.set_defaults(func=cmd_slots)

    sp = sub.add_parser("resource", help="named resources jobs can need: GPUs, licences, boards, with time windows",
                        description="List resources, or define them. A job asks with --needs NAME[=N]; it starts "
                                    "only when every resource it needs has room and an open window. Resources belong "
                                    "to your store: their counts cover your own jobs only, not other users' on the "
                                    "same machine.")
    rsub = sp.add_subparsers(dest="action", metavar="ACTION")
    sp.add_argument("--json", action="store_true")
    sp.set_defaults(func=cmd_resource, action=None)
    rp = rsub.add_parser("ls", help="list resources (default)")
    rp.add_argument("--json", action="store_true")
    rp = rsub.add_parser("add", help="define a resource, or update one",
                         description="Examples:  nodus resource add vivado 2  |  nodus resource add gpu --devices "
                                     "0,1,2,3 --env CUDA_VISIBLE_DEVICES  |  nodus resource add zcu104 1 --window "
                                     "'MO-FR 14:00-18:00' --window 'daily 22:00-06:00' --on-close stop")
    rp.add_argument("name")
    rp.add_argument("capacity", nargs="?", type=int, help="how many jobs (units) at once (default: number of devices)")
    rp.add_argument("--devices", help="comma-separated device ids; each job gets specific free ones")
    rp.add_argument("--env", help="environment variable that receives the allocated device ids, e.g. CUDA_VISIBLE_DEVICES")
    rp.add_argument("--window", action="append", metavar="SPEC",
                    help="when it can be used: 'MO-FR 14:00-18:00', 'daily 22:00-06:00', 'SA,SU', "
                         "'2026-12-24T08:00..2026-12-24T12:00' (repeatable; default: always)")
    rp.add_argument("--on-close", choices=["warn", "stop"], help="jobs still running when a window closes: "
                    "record it (warn, default) or stop them")
    rp.add_argument("--json", action="store_true")
    rp = rsub.add_parser("window", help="replace a resource's time windows")
    rp.add_argument("name")
    rp.add_argument("specs", nargs="*", metavar="SPEC")
    rp.add_argument("--clear", action="store_true", help="remove all windows (always available)")
    rp.add_argument("--json", action="store_true")
    rp = rsub.add_parser("rm", help="remove a resource definition")
    rp.add_argument("name")
    rp.add_argument("--json", action="store_true")

    sp = sub.add_parser("progress", help="report progress from inside a job (milestones optional)",
                        description="Examples, from a job's script:  nodus progress 0.42  |  nodus progress 3/10  "
                                    "|  nodus progress --steps prep train eval  |  nodus progress 5/20 --step train "
                                    "-m 'epoch 5'  |  nodus progress --check case1 --result pass.  Same as appending to $NODUS_PROGRESS, e.g. "
                                    "echo 'train 5/20' >> \"$NODUS_PROGRESS\".")
    sp.add_argument("value", nargs="?", help="a fraction (0.42), a percentage (42%%) or counts (3/10)")
    sp.add_argument("-s", "--step", help="the milestone this is about; moving to another closes the current one")
    sp.add_argument("-m", "--message", help="a short note shown with the progress")
    sp.add_argument("--steps", nargs="+", metavar="NAME", help="declare the milestones up front, in order")
    sp.add_argument("--parallel", action="store_true",
                    help="the job's steps run side by side: reporting one does not close the others "
                         "(also detected when a step comes back after another reported)")
    sp.add_argument("--check", metavar="NAME", help="record a named check (with --result), e.g. a test case")
    sp.add_argument("--result", metavar="RESULT", help="the check's result: pass, fail, skip, or your own word")
    sp.add_argument("--state", metavar="NAME",
                    help="the job's current state (idle, fetching, ...): it may change back and repeat; "
                         "nodus shows the time spent in it")
    sp.add_argument("--cycle", nargs="?", const=True, metavar="N",
                    help="one more cycle done, or with N the absolute count (loops without an end)")
    sp.add_argument("--gauge", action="append", default=[], metavar="NAME=VALUE",
                    help="a level that goes up and down, e.g. queue=42 (repeatable)")
    sp.add_argument("--metric", action="append", default=[], metavar="NAME=VALUE",
                    help="a named number over time, e.g. loss=0.231 (repeatable): nodus keeps the last and best "
                         "values, the trend and a short history")
    sp.add_argument("--metric-spec", action="append", default=[], metavar="SPEC",
                    help="how to read a metric: NAME:min|max[,target=X][,plateau=R/N][,smooth=W], e.g. "
                         "'loss:min,target=0.05,plateau=0.1%%/20' (plateau: improved by less than R over N points)")
    sp.add_argument("--beat", action="store_true",
                    help="say the job is alive (any other report counts too); see submit --stall-after")
    sp.add_argument("--primary", metavar="NAME",
                    help="what compact views show: progress, state, cycles, a gauge's or a metric's name")
    sp.add_argument("--job", metavar="JOB", help="report for this job instead of the one we are running in")
    sp.set_defaults(func=cmd_progress)

    sp = sub.add_parser(
        "adopt", help="register an observation of a running process nodus did not start (or --scan for candidates)",
        description="Observe a running process as a job: it shows in ls/show/the panel with its progress. Observation "
        "is kept apart from execution: nodus never signals, cancels, restarts, retries, schedules or changes it, it "
        "claims no slots or resources, other jobs cannot depend on it, and registering starts nothing (no admission). "
        "`unobserve` only stops watching. nodus cannot see the exit code of a process it did not start: a process that "
        "vanishes only ends the observation (unknown). Completion, failure, a checkpoint stop or a pending retry come "
        "from the owning system's completion record (--completion-file). A resumed run under a new PID is the next "
        "attempt of the same job: nodus adopt NEW_PID --job JOB, or the project's stable --external-id.\n\n"
        "  nodus adopt --scan                       # your background processes nodus does not know\n"
        "  nodus adopt 4242 -n train -p vision --completion-file runs/a/done.json --progress-from tqdm\n"
        "  nodus adopt 4242 -p vision --external-id run-17 --external-attempt 1 \\\n"
        "        --progress-file run/state.json --progress-map done=epoch,total=epochs\n"
        "  nodus adopt 5151 -p vision --external-id run-17 --external-attempt 2   # the resumed run",
        formatter_class=argparse.RawDescriptionHelpFormatter)
    sp.add_argument("pid", nargs="?", type=int, help="process to observe (one of yours)")
    sp.add_argument("--scan", nargs="?", const="", metavar="REGEX",
                    help="list your processes nodus does not know (optionally only commands matching REGEX)")
    sp.add_argument("--all", action="store_true", help="--scan: every process, not just likely background work")
    sp.add_argument("--job", metavar="JOB", help="register the PID as the next attempt of this observed job")
    sp.add_argument("--external-id", metavar="ID",
                    help="the project's own stable id for this logical job; a later PID with the same id (in the same "
                         "project) becomes its next attempt")
    sp.add_argument("--external-attempt", metavar="ID",
                    help="the project's own id for this attempt (recorded; a duplicate is refused)")
    sp.add_argument("-p", "--project", help="project (default: from the process's directory)")
    sp.add_argument("-n", "--name", help="job name")
    sp.add_argument("-s", "--scope", help="namespace inside the project")
    sp.add_argument("-t", "--tag", action="append", default=[], help="tag (repeatable)")
    sp.add_argument("--completion-file", metavar="FILE",
                    help="JSON record its owner writes: exit_code/returncode, or status (completed/ok..., failed/error..., "
                         "checkpoint/preempted/capped..., retry/requeued...); must be newer than the process")
    sp.add_argument("--completion-map", metavar="FIELD=PATH,...",
                    help="where exit_code, status and attempt_id are in that record, e.g. status=result.state,"
                         "attempt_id=run.attempt (with attempt_id, a record for another attempt is ignored)")
    sp.add_argument("--log", metavar="FILE", help="the file it writes its output to (default: its stdout, if a file)")
    sp.add_argument("--sample-every", type=_duration, metavar="DUR",
                    help="time between samples of the process tree's CPU and memory (default 2s; 1s to 1h). "
                         "Slower costs less on a run that lasts days, but CPU a process uses after its last sample "
                         "is missed (short-lived children most). Kept for the job's later attempts")
    sp.add_argument("--blind", action="store_true",
                    help="record as little as possible: no command, directory, git details or log, and only numbers "
                         "from a progress source (implies --no-log; needs -p). Not protection from your own account: "
                         "see docs/confidentiality.md")
    sp.add_argument("--no-log", action="store_true",
                    help="never look for, record, link or read its output (stdout/stderr); also for its later "
                         "attempts. Command, directory, progress and usage are still recorded")
    sp.add_argument("--progress-from", choices=["tqdm"], help="read progress bars printed by tqdm in its log")
    sp.add_argument("--progress-regex", metavar="RE",
                    help="read progress from its log: groups (?P<done>)/(?P<total>), (?P<pct>) or (?P<frac>); "
                         "optional (?P<step>) and (?P<message>)")
    sp.add_argument("--progress-file", metavar="FILE",
                    help="a progress file it already writes: a JSON snapshot it rewrites, or JSONL events")
    sp.add_argument("--progress-format", choices=["json", "jsonl"], help="default: from the extension (.jsonl: events)")
    sp.add_argument("--progress-map", metavar="FIELD=PATH,...",
                    help="nodus field = dotted path in its records; fields: progress (0..1), percent, done, total, "
                         "step, message, steps. E.g. done=state.epoch,total=config.epochs,step=phase")
    sp.add_argument("--tier", choices=["auto", "systemd", "detached"], help="where the watcher runs (default: auto)")
    sp.add_argument("--dry-run", action="store_true", help="show what would be recorded, observe nothing")
    sp.add_argument("--json", action="store_true")
    sp.set_defaults(func=cmd_adopt)

    sp = sub.add_parser("observations", help="list observed jobs: process identity, liveness, attempts, outcome")
    sp.add_argument("-p", "--project")
    sp.add_argument("--active", action="store_true", help="only those still being watched")
    sp.add_argument("--json", action="store_true")
    sp.set_defaults(func=cmd_observations)

    sp = sub.add_parser("blinded", help="allowlist view for blinded projects: opaque ids, liveness, counters, usage",
                        description="Shows only opaque ids, neutral liveness (not started / alive / not alive), "
                        "timestamps, numeric progress and resource use. Never names, commands, paths, environments, "
                        "states, outcomes, evidence, messages or logs. Reads only an allowlist of files, never the "
                        "index or job output, and changes nothing (no refresh, no admission, no writes).")
    sp.add_argument("-p", "--project")
    sp.add_argument("--json", action="store_true")
    sp.set_defaults(func=cmd_blinded)

    sp = sub.add_parser("notify", help="local notifications (opt-in): on/off, list, acknowledge",
                        description="Local only: events are recorded in the store, nothing is sent anywhere. "
                        "`observation.ended` means an observed process is gone, not that its work completed; "
                        "`job.completed`/`job.failed`/`job.checkpoint`/`job.retry` come from its owner's record.")
    sp.add_argument("action", nargs="?", default="ls", choices=["ls", "on", "off", "status", "ack"])
    sp.add_argument("ids", nargs="*", help="ack: event ids or unique prefixes")
    sp.add_argument("--all", action="store_true", help="ls: include acknowledged")
    sp.add_argument("--blinded", action="append", metavar="PROJECT",
                    help="on: this project's events carry only an opaque id and `activity.ended`")
    sp.add_argument("--unblind", action="append", metavar="PROJECT")
    sp.add_argument("--json", action="store_true")
    sp.set_defaults(func=cmd_notify)

    sp = sub.add_parser("unobserve", help="stop observing processes adopted with `nodus adopt` (they are not touched)")
    sp.add_argument("ids", nargs="+", metavar="JOB")
    _ref_opts(sp)
    sp.set_defaults(func=cmd_unobserve)

    sp = sub.add_parser("priority", help="change the priority of waiting jobs (higher starts first)")
    sp.add_argument("priority", type=int, metavar="N")
    sp.add_argument("ids", nargs="+", metavar="JOB")
    _ref_opts(sp)
    sp.set_defaults(func=cmd_priority)

    sp = sub.add_parser("agents", help="set nodus up for AI coding agents: install the skills, print an AGENTS.md block",
                        description="install: copy nodus' agent skills where an agent finds them (Claude Code: "
                        "~/.claude/skills, or PROJECT/.claude/skills with --project-dir; any folder with --dir). "
                        "Only nodus-* skills are replaced. snippet: print a block for a project's AGENTS.md or "
                        "CLAUDE.md, which other agents read. path: where this installation keeps the skills. "
                        "See docs/agents.md.")
    sp.add_argument("action", choices=["install", "snippet", "path"])
    sp.add_argument("agent", nargs="?", choices=["claude"],
                    help="which agent's skills folder (default claude)")
    sp.add_argument("--project-dir", metavar="DIR", help="install into this project instead of for your user")
    sp.add_argument("--dir", metavar="PATH", help="install into this folder")
    sp.add_argument("--dry-run", action="store_true", help="say what would change; change nothing")
    sp.add_argument("-q", "--quiet", action="store_true")
    sp.set_defaults(func=cmd_agents)

    sp = sub.add_parser("recap", help="what ended since you last looked (the panel or this command), and what runs")
    sp.add_argument("--since", metavar="WHEN", help="a duration back (8h, 2d) or a time (\"09:00\"); default: "
                    "when you last looked, or a day")
    sp.add_argument("-p", "--project", help="only this project")
    sp.add_argument("--limit", type=int, default=10, metavar="N", help="jobs listed per group (default 10)")
    sp.add_argument("--keep", action="store_true", help="don't count this as looking (the default with --json "
                    "or when not printing to a terminal)")
    sp.add_argument("--mark", action="store_true", help="count this as looking even with --json or into a pipe")
    sp.add_argument("--json", action="store_true")
    sp.set_defaults(func=cmd_recap)

    sp = sub.add_parser("stores", help="the stores you have used, with their job and project counts (* the current)")
    sp.add_argument("--projects", action="store_true", help="list each store's projects with job counts")
    sp.add_argument("--forget", metavar="PATH", help="drop a store from the list (its files are untouched)")
    sp.add_argument("--json", action="store_true")
    sp.set_defaults(func=cmd_stores)

    sp = sub.add_parser("archive", help="hide finished jobs from ls and watch (records are kept)",
                        description="Archive jobs by hand, or set when finished jobs are archived automatically: "
                        "nodus archive --auto succeeded=3d,failed=2w (default: succeeded, cancelled and skipped "
                        "after 3 days, failed after 14), --auto off, or --auto with no value to show the policy.")
    sp.add_argument("ids", nargs="*", metavar="JOB")
    sp.add_argument("--undo", action="store_true", help="unarchive")
    sp.add_argument("--auto", nargs="?", const="", metavar="POLICY",
                    help="show or set automatic archiving for this store (KIND=DURATION,... | default | off)")
    sp.add_argument("--now", action="store_true", help="with --auto: apply the policy now")
    sp.add_argument("--pack", action="store_true",
                    help="keep archived jobs' records in one zip and their logs gzipped (every archived job "
                         "when none is named); everything reads them as before")
    sp.add_argument("--unpack", action="store_true", help="restore packed jobs' files exactly")
    sp.add_argument("--pack-after", metavar="DUR",
                    help="pack archived jobs automatically this long after archiving (30d), or off (the default)")
    sp.add_argument("--pack-due", action="store_true", help=argparse.SUPPRESS)
    sp.add_argument("--json", action="store_true")
    _ref_opts(sp)
    sp.set_defaults(func=cmd_archive)

    sp = sub.add_parser("rerun", help="start a new attempt of a finished job (it waits for admission like a new job)",
                        description="Request a new attempt. It goes through admission like a new job (slots, flow "
                        "max_parallel, resources, priority, its condition) and runs with your current environment "
                        "(the original one is not kept; differences are recorded, see `nodus show`). Refused for "
                        "unknown jobs (resolve them first) and when the job's condition can no longer be met.")
    sp.add_argument("id", metavar="JOB", help="id, name, scope/name, flow/task, @project/name")
    sp.add_argument("--ignore-condition", action="store_true",
                    help="run it even though its condition can no longer be met (recorded)")
    sp.add_argument("--wait", action="store_true")
    _ref_opts(sp)
    sp.set_defaults(func=cmd_rerun)

    sp = sub.add_parser("resolve", help="record what really happened to a lost/unknown job")
    sp.add_argument("id", metavar="JOB", help="id, name, scope/name, flow/task, @project/name")
    sp.add_argument("--as", dest="as_state", required=True, choices=sorted(S.RESOLVE_TARGETS))
    sp.add_argument("--note")
    _ref_opts(sp)
    sp.set_defaults(func=cmd_resolve)

    sp = sub.add_parser("project", help="per-project settings: how adopt observes a project by default",
                        description="  nodus project ls\n  nodus project show trial\n"
                        "  nodus project set trial --observe blind     # adopt -p trial acts as --blind\n\n"
                        "The setting is a floor: adopt is at least that strict, never less. Weakening it is a change "
                        "of the setting, kept in its history, that affects only later adoptions. Adopting without -p "
                        "into a project set to blind or no-log is refused.",
                        formatter_class=argparse.RawDescriptionHelpFormatter)
    sp.add_argument("action", nargs="?", choices=["ls", "show", "set"], default="ls")
    sp.add_argument("name", nargs="?", metavar="PROJECT")
    sp.add_argument("--observe", choices=["normal", "no-log", "blind"],
                    help="how adopt observes this project's processes at least")
    sp.add_argument("--note", help="why (kept in the setting's history)")
    sp.add_argument("--json", action="store_true")
    sp.set_defaults(func=cmd_project)

    sp = sub.add_parser("stats", help="usage: jobs, CPU-hours and wall-hours; --hist for distributions")
    sp.add_argument("--by", choices=["project", "flow", "tag", "day", "state", "name", "all"], default="project",
                    help="group by (--hist: not flow; 'all' for one group)")
    sp.add_argument("--hist", choices=["wall", "cpu", "mem", "eff", "wait", "outcome"],
                    help="histograms of finished jobs per group: run time, CPU time, peak memory, CPU "
                         "efficiency (cores busy), queue wait, or how they ended (success rate)")
    sp.add_argument("--bins", type=int, default=8, metavar="N", help="bins per histogram (default 8)")
    sp.add_argument("-p", "--project")
    sp.add_argument("--since", metavar="DUR", help="only jobs submitted in the last DUR (e.g. 7d)")
    sp.add_argument("--json", action="store_true")
    sp.set_defaults(func=cmd_stats)

    sp = sub.add_parser("paths", help="where this installation keeps its man page, tldr page, agent skills and store",
                        description="Print where this installation's files are: the interpreter, the package, "
                                    "the man page, the tldr page, the agent skills, and the store. Changes nothing.",
                        epilog="Examples:\n  man -l \"$(nodus paths man)\"\n"
                               "  cp -r \"$(nodus paths skills)\"/nodus-jobs ~/.claude/skills/",
                        formatter_class=argparse.RawDescriptionHelpFormatter)
    sp.add_argument("what", nargs="?", choices=["python", "package", "man", "tldr", "skills", "store"],
                    help="print only this path (for scripts)")
    sp.add_argument("--json", action="store_true")
    sp.set_defaults(func=cmd_paths)

    sp = sub.add_parser("doctor", help="check this machine and report the isolation tier")
    sp.add_argument("--json", action="store_true")
    sp.set_defaults(func=cmd_doctor)

    sp = sub.add_parser("watch", help="live monitor panel (also: plain `nodus` in a terminal)")
    sp.add_argument("-p", "--project", help="only this project")
    sp.add_argument("-n", "--interval", type=float, default=1.0, metavar="SEC", help="refresh period (default 1)")
    sp.add_argument("-a", "--active", action="store_true", help="start showing active jobs only")
    sp.add_argument("--bell", action="store_true", help="ring the terminal bell when a job ends (toggle with b)")
    sp.set_defaults(func=cmd_watch)

    sp = sub.add_parser("tick", help="run one admission pass (normally automatic)")
    sp.add_argument("-q", "--quiet", action="store_true")
    sp.set_defaults(func=cmd_tick)

    sp = sub.add_parser("reindex", help="rebuild the index from the job files")
    sp.set_defaults(func=cmd_reindex)
    return p


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    from . import policy

    for flag, var in (("read_only", policy.READ_ONLY), ("no_logs", policy.NO_LOGS),
                      ("progress_only", policy.PROGRESS_ONLY)):
        if getattr(args, flag, False):
            os.environ[var] = "1"  # also seen by everything this process runs
    if not getattr(args, "func", None):
        if not (sys.stdin.isatty() and sys.stdout.isatty()):
            parser.print_help()
            return 2
        args.project, args.interval, args.active, args.bell = None, 1.0, False, False  # bare `nodus`: the panel
        args.func = cmd_watch
    from ._platform import UnsupportedPlatformError
    from .store import StoreVersionError, UnsafeDirectoryError

    try:
        return args.func(args) or 0
    except (policy.ReadOnlyError, policy.LogsHiddenError, UnsupportedPlatformError, StoreVersionError,
            UnsafeDirectoryError) as e:
        return die(str(e))
    except BrokenPipeError:
        return 0
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    sys.exit(main())
