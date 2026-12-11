"""`nodus watch`: the live monitor panel (Textual).

Layout, after the original nodus dashboard:

    ┌ Jobs ─────────────────────────────────────────────────────────────────────────┐
    │ ● ID  NAME (tree)            STATE   ELAPSED  CPU%  MEM  CPU  STARTED  COMMAND │
    └───────────────────────────────────────────────────────────────────────────────┘
    ┌ Details ──────────────┐┌ Log │ Processes │ Graph ──────────────────────────────┐
    │ state, evidence, ...  ││ path bar + numbered, live log                        │
    └───────────────────────┘└──────────────────────────────────────────────────────┘

The table is a tree: projects > scopes > jobs; flows > tasks; and a job that waits on
another job sits under it (its most recent dependency). Enter/space folds a row.
"""

from __future__ import annotations

import json
import os
import time
from dataclasses import dataclass, field

from rich.text import Text
from textual.app import App, ComposeResult
from textual.binding import Binding
from textual.containers import Horizontal, Vertical
from textual.screen import ModalScreen
from textual.timer import Timer
from textual.widgets import Button, DataTable, Footer, Header, Input, Label, RichLog, Static, TabbedContent, TabPane

from . import api, cli
from . import conditions as C
from . import monitor as M
from . import policy
from . import pools as SL
from . import milestones as MS
from . import registry as R
from . import states as S
from .scheduler import tick
from .util import fmt_duration, fmt_time

STATE_STYLE = {
    S.SUCCEEDED: "green", S.FAILED: "red", S.FAILED_TO_START: "red", S.TIMED_OUT: "red",
    S.RUNNING: "cyan", S.STARTING: "cyan", S.STOPPING: "yellow", S.RUNNING_UNSUPERVISED: "magenta",
    S.LOST: "magenta", S.UNKNOWN: "magenta", S.CANCELLED: "grey50", S.DEPENDENCY_FAILED: "grey50",
    S.SKIPPED: "grey50", S.WAITING: "yellow",
}
ACTIVE_VIEW = S.ACTIVE | {S.UNKNOWN}
LOG_TAIL_BYTES = 256 * 1024
LINE_COUNT_LIMIT = 200 * 2**20  # don't count lines of logs bigger than this (numbers become +n)


def tilde(path: str | None) -> str:
    home = os.path.expanduser("~")
    if path and home != "/" and (path == home or path.startswith(home + os.sep)):
        return "~" + path[len(home):]
    return path or ""


def state_text(state: str, resolved: bool = False) -> Text:
    return Text(state + ("*" if resolved else ""), style=STATE_STYLE.get(state, ""))


PROG_W = 34


def bar_text(frac, width: int, state: str, now: float | None = None) -> Text:
    t = Text()
    for seg, style in MS.bar_segments(frac, width, state, now):
        t.append(seg, style=style)
    return t


def progress_cell(pg: dict, state: str, now: float) -> Text:
    """Table cell: a coloured bar, the percentage, and the current milestone with its count."""
    f = pg["fraction"]
    t = bar_text(f, 12, state, now)
    t.append(f" {f * 100:3.0f}%" if f is not None else "    …",
             style="bold" if state in S.LAUNCHED else "")
    cur = next((m for m in pg["milestones"] if m["current"]), None)
    if cur and state not in S.TERMINAL:
        bits = " ".join(x for x in ((cur["name"] if len(pg["milestones"]) > 1 or pg.get("flow") is False else ""),
                                     cur["count"]) if x)
        if pg.get("flow"):
            done = sum(1 for m in pg["milestones"] if m["state"] == S.SUCCEEDED)
            bits = f"{done}/{len(pg['milestones'])}"
        if bits:
            t.append(" " + bits, style="dim")
    elif pg.get("flow") and state in S.TERMINAL:
        done = sum(1 for m in pg["milestones"] if m["state"] == S.SUCCEEDED)
        t.append(f" {done}/{len(pg['milestones'])}", style="dim")
    t.truncate(PROG_W, overflow="ellipsis")
    return t


def dot(state: str | None) -> Text:
    if state is None:
        return Text(" ")
    return Text("●", style=STATE_STYLE.get(state, "white"))


@dataclass
class Node:
    key: str
    kind: str  # project | scope | flow | job
    label: str
    row: dict | None = None
    children: list = field(default_factory=list)
    project: str = ""
    scope: str = ""


# --------------------------------------------------------------------------- modals


class Confirm(ModalScreen[bool]):
    """Red warning dialog, as in the original dashboard."""

    BINDINGS = [Binding("y", "yes", "Yes"), Binding("n,escape", "no", "No")]
    DEFAULT_CSS = """
    Confirm { align: center middle; }
    #box { width: 60%; height: auto; background: $error-darken-2; border: thick $error; padding: 1 2; }
    #msg { width: 100%; content-align: center middle; text-align: center; padding-bottom: 1; color: white; }
    #buttons { width: 100%; height: auto; align: center middle; }
    #buttons Button { margin: 0 2; }
    """

    def __init__(self, message: str):
        super().__init__()
        self.message = message

    def compose(self) -> ComposeResult:
        with Vertical(id="box"):
            yield Label(f"⚠  {self.message}", id="msg")
            with Horizontal(id="buttons"):
                yield Button("Yes (y)", variant="error", id="yes")
                yield Button("No (n)", variant="primary", id="no")

    def on_button_pressed(self, event: Button.Pressed) -> None:
        self.dismiss(event.button.id == "yes")

    def action_yes(self) -> None:
        self.dismiss(True)

    def action_no(self) -> None:
        self.dismiss(False)


# --------------------------------------------------------------------------- app


class NodusApp(App):
    TITLE = "nodus"
    CSS = """
    #top { height: 55%; border: round $primary; border-title-align: left; }
    #bottom { height: 45%; }
    #details_box { width: 35%; border: round $primary; border-title-align: left; }
    #right { width: 65%; border: round $primary; border-title-align: left; }
    #details { padding: 0 1; }
    #search { display: none; dock: top; }
    #search.visible { display: block; }
    #logpath { background: purple; color: white; padding: 0 1; height: 1; }
    DataTable { height: 1fr; }
    #graph { padding: 0 1; }
    """
    BINDINGS = [
        Binding("q", "quit", "Quit"),
        Binding("k", "kill", "Kill"),
        Binding("r", "rerun", "Rerun"),
        Binding("d", "archive", "Archive"),
        Binding("a", "toggle_active", "Active/All"),
        Binding("slash", "search", "Search"),
        Binding("escape", "escape", "Unfocus", show=False),
        Binding("space", "toggle_fold", "Fold", show=False),
        Binding("plus", "expand_all", "Expand all", show=False),
        Binding("minus", "collapse_all", "Collapse all", show=False),
        Binding("l", "tab('log')", "Log"),
        Binding("p", "tab('procs')", "Processes"),
        Binding("g", "tab('graph')", "Graph"),
        Binding("f", "toggle_follow", "Follow", show=False),
        Binding("t", "tick", "Tick", show=False),
        Binding("right_square_bracket", "priority(1)", "Priority +", show=False),
        Binding("left_square_bracket", "priority(-1)", "Priority -", show=False),
    ]

    COLUMNS = (("", "dot", 1), ("ID", "id", 6), ("NAME", "name", 34), ("STATE", "state", 18),
               ("PROGRESS", "progress", PROG_W), ("ETA", "eta", 7), ("ELAPSED", "elapsed", 8), ("CPU%", "cpu_pct", 6), ("MEM", "mem", 7), ("CPU", "cpu", 8),
               ("STARTED", "started", 11), ("COMMAND", "cmd", None))

    def __init__(self, store, project: str | None = None, interval: float = 1.0, active_only: bool = False,
                 max_jobs: int = 2000, read_only: bool = False, no_logs: bool = False):
        super().__init__()
        from . import policy

        self.read_only = read_only or policy.read_only()  # never admits, cancels, reruns or changes anything
        self.no_logs = no_logs or policy.no_logs()  # never opens a job's output
        self.store = store
        self.project_filter = project
        self.interval = interval
        self.active_only = active_only
        self.max_jobs = max_jobs
        self.search = ""
        self.folded: dict[str, bool] = {}
        self.nodes: dict[str, Node] = {}
        self.row_keys: list[str] = []
        self.row_cells: dict[str, tuple] = {}
        self.selected: str | None = None
        self.rates = M.RateTracker()
        self.progress = MS.Reader()
        self.prog_done: dict[int, tuple] = {}  # finished jobs: (attempts, summary), never re-read
        self.proc_rates = M.RateTracker()
        self.live: dict[int, dict] = {}
        self.cycle = 0
        self.follow = True
        self.log_job: tuple | None = None
        self.log_pos = 0
        # Lifecycle. The panel owns its refresh timers and stops them before it starts closing, so no
        # refresh, admission tick or log read runs while widgets are being removed. Every callback that
        # Textual may deliver late (timers, messages, dialog results) checks _live() first.
        self._refresh_timers: list[Timer] = []
        self._stopping = False
        self.log_line = 0
        self.log_partial = b""
        cli.FORCE_COLOR = True

    # ------------------------------------------------------------------ layout
    def compose(self) -> ComposeResult:
        yield Header(show_clock=True)
        with Vertical(id="top"):
            yield Input(placeholder="filter: id, name, command, project, state…  (Enter: keep, Esc: clear)", id="search")
            yield DataTable(id="jobs", cursor_type="row", zebra_stripes=True)
        with Horizontal(id="bottom"):
            with Vertical(id="details_box"):
                yield Static("", id="details")
            with Vertical(id="right"):
                with TabbedContent(id="tabs", initial="log"):
                    with TabPane("Log", id="log"):
                        yield Static("No job selected.", id="logpath")
                        yield RichLog(id="logview", highlight=False, markup=False, wrap=False, auto_scroll=True,
                                      max_lines=20000)
                    with TabPane("Processes", id="procs"):
                        yield DataTable(id="proctable", cursor_type="row", zebra_stripes=True)
                    with TabPane("Graph", id="graph_pane"):
                        yield Static("", id="graph")
        yield Footer()

    def on_mount(self) -> None:
        self.query_one("#top").border_title = f"Jobs @ {tilde(self.store.home)}"
        self.query_one("#details_box").border_title = "Details"
        self.query_one("#right").border_title = "Job"
        t = self.query_one("#jobs", DataTable)
        for label, key, width in self.COLUMNS:
            t.add_column(label, key=key, width=width)
        pt = self.query_one("#proctable", DataTable)
        for label, key in (("PID", "pid"), ("PPID", "ppid"), ("ROLE", "role"), ("CPU%", "cpu"), ("RSS", "rss"),
                           ("ST", "st"), ("COMMAND", "cmd")):
            pt.add_column(label, key=key)
        self.refresh_all(force_tick=True)
        def first(states):
            return next((i for i, k in enumerate(self.row_keys) if k.startswith("j:")
                         and self.nodes[k].row["state"] in states), None)

        first_active = first(S.LAUNCHED)
        first_active = first(ACTIVE_VIEW) if first_active is None else first_active
        if first_active is not None:
            t.move_cursor(row=first_active, animate=False)
        self._refresh_timers = [self.set_interval(self.interval, self.refresh_all),
                                self.set_interval(0.5, self.refresh_log)]
        t.focus()

    # ------------------------------------------------------------------ lifecycle
    def _live(self) -> bool:
        """True while the panel is running and not closing: only then may it refresh, draw or act."""
        return self.is_running and not self._stopping

    def _stop_refresh(self) -> None:
        """Stop the refresh timers for good (idempotent). Nothing is drawn, read or admitted after."""
        self._stopping = True
        for timer in self._refresh_timers:
            timer.stop()
        self._refresh_timers.clear()

    def exit(self, *args, **kwargs) -> None:
        self._stop_refresh()
        super().exit(*args, **kwargs)

    def on_unmount(self) -> None:
        self._stop_refresh()

    # ------------------------------------------------------------------ data
    def _query_rows(self) -> list[dict]:
        db = self.store.db
        cols = ("id, kind, parent, project, scope, name, key, state, resolved, attempts, created, started, ended,"
                " cpu_s, maxrss_kb, cmd, priority, slots, queue, needs, alloc")
        q = f"SELECT {cols} FROM jobs WHERE parent IS NULL AND archived=0"
        args: list = []
        if self.project_filter:
            q += " AND project=?"
            args.append(self.project_filter)
        q += " ORDER BY id DESC LIMIT ?"
        args.append(self.max_jobs)
        top = [dict(r) for r in db.execute(q, args)]
        flows = [r["id"] for r in top if r["kind"] == "flow"]
        tasks = []
        for i in range(0, len(flows), 500):
            chunk = flows[i:i + 500]
            tasks += [dict(r) for r in db.execute(
                f"SELECT {cols} FROM jobs WHERE parent IN ({','.join('?' * len(chunk))})", chunk)]
        return top + tasks

    def _deps(self, ids: list[int]) -> dict[int, list[int]]:
        out: dict[int, list[int]] = {}
        for i in range(0, len(ids), 500):
            chunk = ids[i:i + 500]
            for r in self.store.db.execute(
                    f"SELECT job, dep FROM deps WHERE job IN ({','.join('?' * len(chunk))})", chunk):
                out.setdefault(r["job"], []).append(r["dep"])
        return out

    def build_tree(self) -> list[Node]:
        rows = self._query_rows()
        byid = {r["id"]: r for r in rows}
        deps = self._deps(list(byid))
        nodes: dict[str, Node] = {}
        roots: list[Node] = []

        def container(project: str, scope: str) -> Node:
            pk = f"p:{project}"
            if pk not in nodes:
                nodes[pk] = Node(pk, "project", project, project=project)
                roots.append(nodes[pk])
            parent, path = nodes[pk], ""
            for part in scope.split("/") if scope else []:
                path = f"{path}/{part}" if path else part
                sk = f"s:{project}:{path}"
                if sk not in nodes:
                    nodes[sk] = Node(sk, "scope", part, project=project, scope=path)
                    parent.children.append(nodes[sk])
                parent = nodes[sk]
            return parent

        for r in sorted(rows, key=lambda r: r["id"]):
            k = f"j:{r['id']}"
            nodes[k] = Node(k, "flow" if r["kind"] == "flow" else "job", r["name"] or r["key"] or "", row=r,
                            project=r["project"], scope=r["scope"] or "")
        for r in sorted(rows, key=lambda r: r["id"]):
            node = nodes[f"j:{r['id']}"]
            same = [d for d in deps.get(r["id"], []) if d in byid and byid[d]["parent"] == r["parent"]
                    and (r["parent"] is not None or (byid[d]["project"], byid[d]["scope"]) == (r["project"], r["scope"]))]
            if same:  # nest under the most recent dependency in the same container
                nodes[f"j:{max(same)}"].children.append(node)
            elif r["parent"] is not None:
                if f"j:{r['parent']}" in nodes:
                    nodes[f"j:{r['parent']}"].children.append(node)
            else:
                container(r["project"], r["scope"] or "").children.append(node)
        def newest(n: Node) -> int:
            if "_newest" not in n.__dict__:
                n._newest = max([n.row["id"] if n.row else 0] + [newest(c) for c in n.children])
            return n._newest

        def order(n: Node) -> None:
            if n.kind == "flow" or (n.row is not None and n.row["parent"] is not None):
                # inside a flow, tasks keep their natural (submission) order
                n.children.sort(key=lambda c: c.row["id"] if c.row else 0)
            else:  # newest first, scopes before jobs
                n.children.sort(key=lambda c: (c.row is not None, -newest(c)))
            for c in n.children:
                order(c)

        for r in roots:
            order(r)
        roots.sort(key=lambda n: -newest(n))
        self.nodes = nodes
        return roots

    def _matches(self, n: Node) -> bool:
        if n.row is None:
            return False
        if self.active_only and n.row["state"] not in ACTIVE_VIEW:
            return False
        if self.search:
            r = n.row
            hay = f"{r['id']} {r['name'] or ''} {r['key'] or ''} {r['cmd'] or ''} {r['project']} {r['scope']} {r['state']}"
            if self.search.lower() not in hay.lower():
                return False
        return True

    def _visible(self, n: Node, memo: dict) -> bool:
        if n.key not in memo:
            kids = [self._visible(c, memo) for c in n.children]  # evaluate all: memo for flattening
            memo[n.key] = self._matches(n) or any(kids)
        return memo[n.key]

    def _is_folded(self, n: Node) -> bool:
        if n.key in self.folded:
            return self.folded[n.key]
        if n.kind == "flow":
            return n.row["state"] in S.TERMINAL and not self.search
        return False

    def _agg(self, n: Node, acc: dict, flow: int | None = None) -> dict:
        """Counts of job states and live CPU%/memory over a subtree.

        *flow*: count only that flow's own tasks. A job that depends on the flow is drawn under it
        too, but is not one of its tasks."""
        for c in n.children:
            if flow is not None and c.row is not None and c.row["parent"] != flow:
                continue
            if c.row is not None and c.kind == "job":
                st = c.row["state"]
                acc["counts"][st] = acc["counts"].get(st, 0) + 1
                lv = self.live.get(c.row["id"])
                if lv:
                    acc["cpu_pct"] += lv.get("cpu_pct") or 0
                    acc["mem"] += lv.get("mem_bytes") or 0
                if c.row["cpu_s"]:
                    acc["cpu_s"] += c.row["cpu_s"]
            self._agg(c, acc, flow)
        return acc

    def flatten(self, roots: list[Node]) -> list[tuple[str, tuple]]:
        memo: dict = {}
        out: list[tuple[str, tuple]] = []

        def walk(n: Node, prefix: str, last: bool, depth: int):
            if not self._visible(n, memo):
                return
            kids = [c for c in n.children if self._visible(c, memo)]
            folded = self._is_folded(n)
            arrow = ("▸ " if folded else "▾ ") if kids else "  "
            branch = "" if depth == 0 else ("└─" if last else "├─")
            out.append((n.key, self.cells(n, prefix + branch + arrow, folded, kids)))
            if folded:
                return
            child_prefix = prefix + ("" if depth == 0 else ("  " if last else "│ "))
            for i, c in enumerate(kids):
                walk(c, child_prefix, i == len(kids) - 1, depth + 1)

        for i, r in enumerate(roots):
            walk(r, "", i == len(roots) - 1, 0)
        return out

    def cells(self, n: Node, prefix: str, folded: bool, kids: list) -> tuple:
        now = time.time()
        if n.row is None:  # project / scope
            acc = self._agg(n, {"counts": {}, "cpu_pct": 0.0, "mem": 0, "cpu_s": 0.0})
            summary = Text()
            for st in (S.RUNNING, S.STARTING, S.WAITING, S.FAILED, S.SUCCEEDED, S.CANCELLED):
                if acc["counts"].get(st):
                    summary.append(f"{acc['counts'][st]}{cli.SYM[st]} ", style=STATE_STYLE.get(st, ""))
            others = sum(v for k, v in acc["counts"].items()
                         if k not in (S.RUNNING, S.STARTING, S.WAITING, S.FAILED, S.SUCCEEDED, S.CANCELLED))
            if others:
                summary.append(f"{others}·", style="magenta")
            name = Text(prefix) + Text(n.label, style="bold" if n.kind == "project" else "bold italic")
            return (Text(" "), Text(""), name, summary, Text(""), Text(""), Text(""),
                    Text(f"{acc['cpu_pct']:.0f}" if acc["cpu_pct"] else ""), Text(M.fmt_bytes(acc["mem"]) if acc["mem"] else ""),
                    Text(fmt_duration(acc["cpu_s"]) if acc["cpu_s"] else ""), Text(""), Text(""))
        r = n.row
        st = r["state"]
        lv = self.live.get(r["id"]) or {}
        elapsed = (r["ended"] or now) - r["started"] if r["started"] else None
        name = Text(prefix) + Text(n.label or "-", style="bold" if n.kind == "flow" else "")
        if r["priority"]:
            name.append(f" p{r['priority']}", style="magenta")
        if n.kind == "flow":
            acc = self._agg(n, {"counts": {}, "cpu_pct": 0.0, "mem": 0, "cpu_s": 0.0}, flow=r["id"])
            name.append(f"  ({sum(acc['counts'].values())} tasks)", style="dim")
            lv = {"cpu_pct": acc["cpu_pct"], "mem_bytes": acc["mem"]}
        cpu_pct = lv.get("cpu_pct")
        shown = Text("queued", style="yellow italic") if st == S.WAITING and r["queue"] else \
            state_text(st, bool(r["resolved"]))
        pg = self._progress(r)
        prog, left = Text(""), Text("")
        if pg:
            prog = progress_cell(pg, st, now)
            secs = MS.eta(None, pg["fraction"], r["started"], now) if st in S.LAUNCHED else None
            left = Text(fmt_duration(secs) if secs else ("done" if st == S.SUCCEEDED else ""),
                        style="dim" if st == S.SUCCEEDED else "")
        elif st == S.WAITING and n.kind != "flow":
            secs = MS.start_eta(self.store, r["id"], now, self.progress)  # inherited from what it waits on
            if secs:
                left = Text(f"~{fmt_duration(secs)}", style="dim italic")
        return (dot(st), Text(str(r["id"]), style="dim"), name, shown, prog, left,
                Text(fmt_duration(elapsed) if elapsed is not None else "-"),
                Text(f"{cpu_pct:.0f}" if cpu_pct else ("" if st in S.TERMINAL else "-")),
                Text(M.fmt_bytes(lv.get("mem_bytes")) if lv.get("mem_bytes") else ""),
                Text(fmt_duration(lv.get("cpu_s") if lv.get("cpu_s") is not None else r["cpu_s"])
                     if (lv.get("cpu_s") is not None or r["cpu_s"] is not None) else ""),
                Text(fmt_time(r["started"])[5:16] if r["started"] else ""),
                Text(policy.HIDDEN if policy.progress_only() else cli._one_line(r["cmd"])[:200], style="dim"))

    def _progress(self, r: dict) -> dict | None:
        """Progress to draw for a row; finished jobs are read once."""
        jid = r["id"]
        if r["state"] in S.TERMINAL:
            hit = self.prog_done.get(jid)
            if hit and hit[0] == (r["attempts"], r["state"]):
                return hit[1]
            pg = MS.summary(self.store, jid, r["state"], self.progress)
            self.prog_done[jid] = ((r["attempts"], r["state"]), pg)
            return pg
        if r["state"] == S.WAITING and r["kind"] != "flow":
            return None
        return MS.summary(self.store, jid, r["state"], self.progress)

    def sample_live(self) -> None:
        running = [r["id"] for r in self.store.db.execute(
            "SELECT id FROM jobs WHERE kind='task' AND state IN (%s)" % ",".join("?" * len(S.LAUNCHED)),
            tuple(S.LAUNCHED))]
        live = {}
        for jid in running:
            u = M.job_usage(self.store, jid)
            if u:
                u["cpu_pct"] = self.rates.rate(jid, u["cpu_s"])
                live[jid] = u
        self.rates.forget_except(live)
        self.live = live

    # ------------------------------------------------------------------ refresh
    def refresh_all(self, force_tick: bool = False) -> None:
        if not self._live():  # a timer or callback delivered while closing: draw and admit nothing
            return
        try:
            if not self.read_only and (force_tick or self.cycle % 5 == 0):
                tick(self.store)
            else:
                self.store.refresh_active()
        except Exception as e:  # noqa: BLE001 - never let a refresh kill the UI
            self.notify(f"refresh failed: {e}", severity="error")
        self.cycle += 1
        self.sample_live()
        rows = self.flatten(self.build_tree())
        self.update_table(rows)
        self.update_header()
        self.update_panels()

    def update_table(self, rows: list[tuple[str, tuple]]) -> None:
        t = self.query_one("#jobs", DataTable)
        keys = [k for k, _ in rows]
        cols = [c[1] for c in self.COLUMNS]
        if keys == self.row_keys:
            for k, cells in rows:
                old = self.row_cells.get(k)
                for i, c in enumerate(cells):
                    if old is None or str(old[i]) != str(c) or old[i].style != c.style:
                        t.update_cell(k, cols[i], c)
                self.row_cells[k] = cells
            return
        sel = self.selected
        t.clear()
        for k, cells in rows:
            t.add_row(*cells, key=k)
        self.row_keys = keys
        self.row_cells = dict(rows)
        if sel in keys:
            t.move_cursor(row=keys.index(sel), animate=False)
        elif keys:
            t.move_cursor(row=min(t.cursor_row, len(keys) - 1), animate=False)

    def update_header(self) -> None:
        counts: dict[str, int] = {}
        for r in self.store.db.execute("SELECT state, COUNT(*) n FROM jobs WHERE kind='task' AND archived=0 GROUP BY state"):
            counts[r["state"]] = r["n"]
        parts = [f"{counts[s]} {s}" for s in (S.RUNNING, S.WAITING, S.FAILED, S.SUCCEEDED) if counts.get(s)]
        pools = [p for p in SL.summary(self.store) if p["limit"] is not None]
        if pools:
            parts.append(" ".join(f"{'slots' if p['pool'] == '' else p['pool']} {p['used']}/{p['limit']}"
                                  for p in pools))
        for r in R.summary(self.store, time.time()):
            mark = "" if r["open"] else " (closed)"
            parts.append(f"{r['name']} {r['used']}/{r['capacity']}{mark}")
        mode = "active only" if self.active_only else "all"
        mode += " · read-only" * self.read_only + " · no logs" * self.no_logs
        filt = f" · filter '{self.search}'" if self.search else ""
        self.sub_title = f"{' · '.join(parts) or 'no jobs'} · {mode}{filt} · every {self.interval:g}s"

    def _selected_job(self) -> int | None:
        if self.selected and self.selected.startswith("j:"):
            return int(self.selected[2:])
        return None

    def update_panels(self) -> None:
        self.query_one("#details", Static).update(self.details_text())
        tabs = self.query_one("#tabs", TabbedContent)
        if tabs.active == "procs":
            self.update_procs()
        elif tabs.active == "graph_pane" and self.cycle % 2 == 0:
            self.update_graph()

    # ------------------------------------------------------------------ panels
    def details_text(self) -> Text:
        key = self.selected
        if not key or key not in self.nodes:
            return Text("Select a job.", style="dim")
        n = self.nodes[key]
        out = Text()

        def line(label: str, value, style: str = ""):
            out.append(f"{label:<10} ", style="bold")  # always a space before the value
            out.append_text(value if isinstance(value, Text) else Text(str(value), style=style))
            out.append("\n")

        if n.row is None:
            acc = self._agg(n, {"counts": {}, "cpu_pct": 0.0, "mem": 0, "cpu_s": 0.0})
            line("Project", n.project)
            if n.scope:
                line("Scope", n.scope)
            line("Reference", self.store.path(n.project, n.scope, "<name>"))
            line("Jobs", sum(acc["counts"].values()))
            for st, c in sorted(acc["counts"].items()):
                line(f"  {st}", c, STATE_STYLE.get(st, ""))
            line("CPU used", fmt_duration(acc["cpu_s"]))
            if acc["cpu_pct"]:
                line("CPU now", f"{acc['cpu_pct']:.0f}%")
                line("Memory now", M.fmt_bytes(acc["mem"]))
            return out
        jid = n.row["id"]
        try:
            spec = self.store.spec(jid)
            st = self.store.status(jid, spec)
        except Exception as e:  # noqa: BLE001
            return Text(f"cannot read job {jid}: {e}", style="red")
        line("Job", f"{jid}  {self.store.ref_of(jid)}")
        line("State", state_text(st["state"], st.get("resolved")))
        self._details_progress(jid, st, line, out)
        if n.row.get("queue") and st["state"] == S.WAITING:
            line("Queued", Text(n.row["queue"], style="yellow"))
        if spec.get("kind") != "flow" and (n.row.get("priority") or n.row.get("slots", 1) != 1):
            line("Priority", f"{n.row.get('priority', 0)}   slots {n.row.get('slots', 1)}")
        if spec.get("needs"):
            alloc = json.loads(n.row.get("alloc") or "{}") if st["state"] in S.LAUNCHED else {}
            parts = []
            for name, k in spec["needs"].items():
                devs = (alloc.get(name) or {}).get("devices")
                parts.append(f"{name}={k}" + (f" → {','.join(devs)}" if devs else ""))
            line("Needs", ", ".join(parts) + ("  (within window)" if spec.get("within_window") else ""))
        for ev in st.get("evidence", [])[:1 if policy.progress_only() else 4]:
            line("", Text(policy.HIDDEN if policy.progress_only() else ev, style="dim"))
        if spec.get("kind") == "flow":
            line("Tasks", st.get("tasks"))
            for s_, c in sorted((st.get("counts") or {}).items()):
                line(f"  {s_}", c, STATE_STYLE.get(s_, ""))
            if spec.get("max_parallel"):
                line("Parallel", f"at most {spec['max_parallel']}")
        else:
            line("Command", policy.HIDDEN if policy.progress_only() else spec.get("display") or "")
            line("Cwd", policy.HIDDEN if policy.progress_only() else tilde(spec.get("cwd")))
            if spec.get("when"):
                lookup = cli._lookup_fn(self.store)
                line("Condition", Text.from_ansi(C.explain(C.parse(spec["when"]), lookup, label=self.store.label)))
            shim = self._shim(jid)
            if shim:
                line("PID", f"{shim['job']['pid']}  (supervisor {shim['shim']['pid']})")
            atts = self.store.attempts(jid)
            if atts:
                intent = self._read(jid, atts[-1], "intent.json") or {}
                line("Attempt", f"{atts[-1]} of {len(atts)} · {intent.get('tier', '?')}"
                     + (f" · {intent['unit']}" if intent.get("unit") else ""))
        line("Submitted", fmt_time(spec.get("created")))
        if st.get("started"):
            line("Started", fmt_time(st["started"]))
        if st.get("ended"):
            line("Ended", fmt_time(st["ended"]))
        if st.get("started"):
            line("Runtime", fmt_duration((st.get("ended") or time.time()) - st["started"]))
        lv = self.live.get(jid)
        if lv:
            line("CPU now", f"{lv.get('cpu_pct') or 0:.0f}%  ({lv['nprocs']} processes)")
            line("Memory", M.fmt_bytes(lv["mem_bytes"]))
        if st.get("cpu_s") is not None:
            line("CPU used", f"{st['cpu_s']:.2f} s ({st.get('cpu_source')})")
        if st.get("memory_peak_bytes"):
            line("Mem peak", M.fmt_bytes(st["memory_peak_bytes"]))
        if st.get("exit_code") is not None or st.get("signal"):
            line("Exit", st.get("signal") or st.get("exit_code"))
        g = None if policy.progress_only() else (spec.get("provenance") or {}).get("git")
        if g:
            line("Git", f"{(g.get('commit') or '')[:10]} {g.get('branch') or ''}{' (dirty)' if g.get('dirty') else ''}")
        if spec.get("tags"):
            line("Tags", ", ".join(spec["tags"]))
        return out

    def _details_progress(self, jid: int, st: dict, line, out: Text) -> None:
        pg = MS.summary(self.store, jid, st["state"], self.progress)
        if not pg:
            return
        now = time.time()
        width = max(24, self.query_one("#details").size.width - 2)
        f = pg["fraction"]
        head = bar_text(f, max(8, width - 11 - 14), st["state"], now)
        head.append(f" {f * 100:3.0f}%" if f is not None else "    …", style="bold")
        secs = MS.eta(None, f, st.get("started"), now) if st["state"] in S.LAUNCHED else None
        if secs:
            head.append(f"  eta {fmt_duration(secs)}", style="dim")
        line("Progress", head)
        if pg.get("message"):
            line("", Text(pg["message"], style="italic"))
        ms = pg["milestones"]
        if len(ms) > 1 or (ms and ms[0]["name"]):
            nw = min(16, max(len(m["name"]) for m in ms) or 1)
            bw = max(6, width - nw - 4 - 5 - 8)
            for m in ms:
                t = Text("  ")
                if m["current"]:
                    t.append("▸ ", style="bold " + MS.STYLE.get(m["state"], ""))
                elif m["closed"] or m["state"] == S.SUCCEEDED:
                    t.append("✓ ", style=MS.STYLE["succeeded"])
                else:
                    t.append("  ")
                t.append(f"{(m['name'] or '-')[:nw]:<{nw}} ", style="bold" if m["current"] else "")
                ms_state = "cancelled" if m["short"] else m["state"]
                t.append_text(bar_text(m["fraction"], bw, ms_state, now))
                t.append(f" {m['fraction'] * 100:3.0f}%" if m["fraction"] is not None else "    ·")
                if m["count"]:
                    t.append(f" {m['count']}", style="dim")
                if m["short"]:
                    t.append(" moved on", style="dim italic")
                out.append_text(t)
                out.append("\n")

    def _read(self, jid: int, n: int, name: str):
        from .util import read_json

        return read_json(os.path.join(self.store.attempt_dir(jid, n), name))

    def _shim(self, jid: int):
        atts = self.store.attempts(jid)
        return self._read(jid, atts[-1], "shim.json") if atts else None

    def update_procs(self) -> None:
        pt = self.query_one("#proctable", DataTable)
        jid = self._selected_job()
        procs = []
        if jid is not None:
            node = self.nodes.get(f"j:{jid}")
            if node and node.kind == "flow":  # a flow: the processes of each of its running tasks
                for c in self.store.children(jid):
                    if c in self.live:
                        procs += [dict(p, task=self.store.label(c), owner=c) for p in M.job_processes(self.store, c)]
            else:
                procs = [dict(p, owner=jid) for p in M.job_processes(self.store, jid)]
        rows = []
        for p in procs:
            pct = self.proc_rates.rate((p["owner"], p["pid"], p["starttime"]), p["cpu_s"])
            role_style = {"supervisor": "dim", "job": "bold"}.get(p["role"], "")
            role = p["task"] if p.get("task") and p["role"] == "supervisor" else p["role"]
            rows.append((str(p["pid"]), (Text(str(p["pid"]), style=role_style), Text(str(p["ppid"]), style="dim"),
                         Text(role, style=role_style), Text(f"{pct:.0f}" if pct is not None else "-"),
                         Text(M.fmt_bytes(p["rss_bytes"])), Text(p["state"]),
                         Text("  " * p["depth"] + ("nodus supervisor" if p["role"] == "supervisor"
                                                   else policy.HIDDEN if policy.progress_only()
                                                   else p["cmd"].replace("\n", " ")[:300])))))
        pt.clear()
        for k, cells in rows:
            pt.add_row(*cells, key=k)
        if not rows:
            pt.add_row(Text("-"), Text(""), Text(""), Text(""), Text(""), Text(""),
                       Text("no live processes" if jid else "select a job", style="dim"))

    def update_graph(self) -> None:
        g = self.query_one("#graph", Static)
        key = self.selected
        if not key or key not in self.nodes or self.nodes[key].row is None:
            g.update(Text("Select a job or a flow.", style="dim"))
            return
        jid = self.nodes[key].row["id"]
        spec = self.store.spec(jid)
        out = Text()
        if spec.get("kind") == "flow":
            ids = set(self.store.children(jid))
        else:
            ids = cli._component(self.store, jid)
            lookup = cli._lookup_fn(self.store)
            if spec.get("when"):
                out.append("waits for  ", style="bold")
                out.append_text(Text.from_ansi(C.explain(C.parse(spec["when"]), lookup, label=self.store.label)))
                out.append("\n")
            needed = [r["job"] for r in self.store.db.execute("SELECT job FROM deps WHERE dep=?", (jid,))]
            if needed:
                out.append("needed by  ", style="bold")
                out.append(", ".join(self.store.label(j) for j in needed[:20]) + ("…" if len(needed) > 20 else ""))
                out.append("\n")
            out.append("\n")
        if len(ids) > 1 or spec.get("kind") == "flow":
            out.append_text(Text.from_ansi("\n".join(cli.render_tree(self.store, ids))))
        else:
            out.append("no dependencies", style="dim")
        g.update(out)

    # ------------------------------------------------------------------ log
    def refresh_log(self) -> None:
        if not self._live():  # delivered while closing: open no output, draw nothing
            return
        jid = self._selected_job()
        log = self.query_one("#logview", RichLog)
        bar = self.query_one("#logpath", Static)
        if self.no_logs:  # nothing below this line may run: it opens the job's output
            if self.log_job != "hidden":
                log.clear()
                bar.update("Logs are not shown (no-logs mode): job output is never opened.")
                self.log_job = "hidden"
            return
        if jid is None:
            if self.log_job is not None:
                log.clear()
                bar.update("No job selected.")
                self.log_job = None
            return
        atts = self.store.attempts(jid)
        if not atts:
            if self.log_job != (jid, 0):
                log.clear()
                node = self.nodes.get(f"j:{jid}")
                bar.update("A flow has no output of its own: select one of its tasks." if node and node.kind == "flow"
                           else f"Job {jid} has not started yet.")
                self.log_job = (jid, 0)
            return
        n = atts[-1]
        path = os.path.join(self.store.attempt_dir(jid, n), "output.log")
        try:
            size = os.path.getsize(path)
        except OSError:
            size = None
        if self.log_job != (jid, n) or (size is not None and size < self.log_pos):
            log.clear()
            self.log_job = (jid, n)
            self.log_partial = b""
            shown = os.path.relpath(path, self.store.home)
            bar.update(Text(f"Log: {shown}" + ("" if size is not None else "  (not created yet)"),
                            no_wrap=True, overflow="ellipsis"))
            start = max(0, (size or 0) - LOG_TAIL_BYTES)
            self.log_line = self._count_lines(path, start) if start else 0
            self.log_pos = start
            if start:
                self.log_skip_partial = True
                log.write(Text(f"… {start:,} earlier bytes not shown (nodus logs {jid} for everything)", style="dim italic"))
            else:
                self.log_skip_partial = False
        if size is None or size == self.log_pos:
            return
        try:
            with open(path, "rb") as f:
                f.seek(self.log_pos)
                data = f.read(4 * 2**20)
        except OSError:
            return
        self.log_pos += len(data)
        data = self.log_partial + data
        lines = data.split(b"\n")
        self.log_partial = lines.pop()
        if self.log_skip_partial and lines:
            lines.pop(0)
            self.log_skip_partial = False
        width = 6
        for raw in lines:
            self.log_line += 1
            line = raw.decode(errors="replace").rsplit("\r", 1)[-1]
            t = Text(f"{self.log_line:>{width}} │ ", style="dim")
            t.append_text(Text.from_ansi(line))
            log.write(t, scroll_end=self.follow)

    @staticmethod
    def _count_lines(path: str, upto: int) -> int:
        if upto > LINE_COUNT_LIMIT:
            return 0
        n = 0
        with open(path, "rb") as f:
            left = upto
            while left > 0:
                chunk = f.read(min(left, 2**20))
                if not chunk:
                    break
                n += chunk.count(b"\n")
                left -= len(chunk)
        return n

    # ------------------------------------------------------------------ events
    def on_data_table_row_highlighted(self, event: DataTable.RowHighlighted) -> None:
        if not self._live() or event.data_table.id != "jobs" or event.row_key is None:
            return
        key = event.row_key.value
        if key != self.selected:
            self.selected = key
            self.query_one("#details", Static).update(self.details_text())
            self.refresh_log()
            tabs = self.query_one("#tabs", TabbedContent)
            if tabs.active == "procs":
                self.update_procs()
            elif tabs.active == "graph_pane":
                self.update_graph()

    def on_data_table_row_selected(self, event: DataTable.RowSelected) -> None:
        if self._live() and event.data_table.id == "jobs":
            self.action_toggle_fold()

    def on_tabbed_content_tab_activated(self, event: TabbedContent.TabActivated) -> None:
        if not self._live():
            return
        self.update_panels()
        if self.query_one("#tabs", TabbedContent).active == "graph_pane":
            self.update_graph()

    def on_input_changed(self, event: Input.Changed) -> None:
        if not self._live():
            return
        self.search = event.value.strip()
        self.refresh_view()

    def on_input_submitted(self, event: Input.Submitted) -> None:
        if self._live():
            self.query_one("#jobs", DataTable).focus()

    def refresh_view(self) -> None:
        if not self._live():
            return
        self.update_table(self.flatten(self.build_tree()))
        self.update_header()

    # ------------------------------------------------------------------ actions
    def _jobs_under(self, key: str) -> list[int]:
        n = self.nodes.get(key)
        out: list[int] = []

        def walk(x: Node):
            if x.row is not None:
                out.append(x.row["id"])
            for c in x.children:
                walk(c)

        if n:
            walk(n)
        return out

    def _refuse_read_only(self, what: str) -> bool:
        if self.read_only:
            self.notify(f"read-only mode: cannot {what} here", severity="warning")
        return self.read_only

    def action_kill(self) -> None:
        if self._refuse_read_only("cancel"):
            return
        if not self.selected:
            return
        ids = [j for j in self._jobs_under(self.selected) if self.store.refresh(j)["state"] in S.ACTIVE]
        if self.selected.startswith("j:"):
            ids = [int(self.selected[2:])]  # a job or a flow: cancel it (a flow cancels its tasks)
        if not ids:
            self.notify("nothing to cancel here", severity="warning")
            return
        what = self.store.label(ids[0]) if len(ids) == 1 else f"{len(ids)} active jobs"

        def done(ok: bool | None) -> None:
            if ok and self._live():  # never act on a dialog answer delivered while the panel closes
                res = api.cancel(ids, self.store)
                self.notify("; ".join(f"{self.store.label(j)}: {m}" for j, m in res[:3]), title="cancel")
                self.refresh_all()

        self.push_screen(Confirm(f"Cancel {what}? The whole process tree will be stopped."), done)

    def action_rerun(self) -> None:
        if self._refuse_read_only("rerun"):
            return
        jid = self._selected_job()
        if jid is None:
            return
        try:
            st = api.rerun(jid, self.store)
            self.notify(f"{self.store.label(jid)}: " + ("rerun requested, waiting for admission" if st["state"] == S.WAITING
                                                        else f"attempt {st['attempt']} {st['state']}"), title="rerun")
        except Exception as e:  # noqa: BLE001
            self.notify(str(e), severity="warning", title="rerun")
        self.refresh_all()

    def action_archive(self) -> None:
        if self._refuse_read_only("archive"):
            return
        if not self.selected:
            return
        if self.selected.startswith("j:"):
            ids = [int(self.selected[2:])]
        else:
            ids = [j for j in self._jobs_under(self.selected)
                   if self.store.db.execute("SELECT parent FROM jobs WHERE id=?", (j,)).fetchone()["parent"] is None]
        ids = [j for j in ids if self.store.refresh(j)["state"] in S.TERMINAL]
        if not ids:
            self.notify("only finished jobs can be archived", severity="warning")
            return
        what = self.store.label(ids[0]) if len(ids) == 1 else f"{len(ids)} finished jobs"

        def done(ok: bool | None) -> None:
            if ok and self._live():  # never act on a dialog answer delivered while the panel closes
                api.archive(ids, self.store)
                self.notify(f"archived {what} (nodus ls --archived; nodus archive --undo)", title="archive")
                self.refresh_view()

        self.push_screen(Confirm(f"Archive {what}? They are hidden, not deleted."), done)

    def action_priority(self, delta: int) -> None:
        if self._refuse_read_only("change priorities"):
            return
        jid = self._selected_job()
        if jid is None:
            return
        n = self.store.priority(jid) + delta if self.store.spec(jid).get("kind") != "flow" else \
            max([self.store.priority(c) for c in self.store.children(jid)] or [0]) + delta
        res = api.set_priority([jid], n, self.store)[0][1]
        self.notify(f"{self.store.label(jid)}: {res}", title="priority")
        self.refresh_all()

    def action_toggle_active(self) -> None:
        self.active_only = not self.active_only
        self.refresh_view()

    def action_search(self) -> None:
        inp = self.query_one("#search", Input)
        inp.add_class("visible")
        inp.focus()

    def action_escape(self) -> None:
        inp = self.query_one("#search", Input)
        if inp.has_focus or self.search:
            inp.value = ""
            inp.remove_class("visible")
            self.search = ""
            self.refresh_view()
        self.query_one("#jobs", DataTable).focus()

    def action_toggle_fold(self) -> None:
        if not self.selected or self.selected not in self.nodes:
            return
        n = self.nodes[self.selected]
        if not n.children:
            return
        self.folded[n.key] = not self._is_folded(n)
        self.refresh_view()

    def action_expand_all(self) -> None:
        self.folded = {k: False for k, n in self.nodes.items() if n.children}
        self.refresh_view()

    def action_collapse_all(self) -> None:
        self.folded = {k: True for k, n in self.nodes.items() if n.children and n.kind != "project"}
        self.refresh_view()

    def action_tab(self, tab: str) -> None:
        self.query_one("#tabs", TabbedContent).active = {"graph": "graph_pane"}.get(tab, tab)

    def action_toggle_follow(self) -> None:
        self.follow = not self.follow
        self.notify("following the log" if self.follow else "log follow paused")

    def action_tick(self) -> None:
        if self._refuse_read_only("run admission"):
            return
        self.refresh_all(force_tick=True)


def run(store, project: str | None = None, interval: float = 1.0, active_only: bool = False,
        read_only: bool = False, no_logs: bool = False) -> int:
    NodusApp(store, project=project, interval=interval, active_only=active_only, read_only=read_only,
             no_logs=no_logs).run()
    return 0
