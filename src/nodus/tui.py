"""`nodus watch`: the live monitor panel (Textual).

Layout, after the original nodus dashboard:

    ┌ Jobs ─────────────────────────────────────────────────────────────────────────┐
    │ ● ID  NAME (tree)            STATE   ELAPSED  CPU%  MEM  CPU  STARTED  COMMAND │
    └───────────────────────────────────────────────────────────────────────────────┘
    ┌ Details ──────────────┐┌ Log │ Processes │ Graph ──────────────────────────────┐
    │ state, evidence, ...  ││ path bar + numbered, live log                        │
    └───────────────────────┘└──────────────────────────────────────────────────────┘

The table is a tree: projects > scopes > jobs; flows > tasks; and a job that waits on
another job sits under it (its most recent dependency). Enter/space folds a row. `v` shows a flat
list instead (one row per job, named by its full reference). A click on a column header sorts by it
(again: reverse; `o`: back to the default order); in the tree, siblings are sorted within each
group, groups by their totals. The borders between the panes can be dragged (or `H` `J` `K` `L`).
"""

from __future__ import annotations

import json
import os
import time
from dataclasses import dataclass, field

from rich.segment import Segment
from rich.style import Style
from rich.text import Text
from textual.app import App, ComposeResult, SystemCommand
from textual.binding import Binding
from textual import events
from textual.containers import Horizontal, Vertical, VerticalScroll
from textual.message import Message
from textual.screen import ModalScreen, Screen
from textual.timer import Timer
from textual.strip import Strip
from textual.widget import Widget
from textual.widgets import Button, DataTable, Footer, Header, Input, Label, RichLog, Static, TabbedContent, TabPane

from . import api, cli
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
MARQUEE_STEP = 0.25  # seconds per character when a long name scrolls
MARQUEE_PAUSE = 6  # steps resting on the start before it scrolls


def fit_middle(t: Text, width: int) -> Text:
    """*t* cut to *width* cells by dropping its middle: the start (tree lines, first words) and the
    end, where names usually differ (run-03, seed=7), stay visible."""
    if width is None or len(t.plain) <= width or width < 5:
        return t
    head = (width - 1) * 2 // 3
    tail = width - 1 - head
    return t[:head] + Text("…", style="dim") + t[len(t.plain) - tail:]


TREE_CHARS = " │├└─▸▾·"


def marquee(t: Text, width: int, offset: int) -> Text:
    """A *width*-cell window on *t* that has moved *offset* cells along it, wrapping around. The
    tree lines and fold arrow in front of the name stay where they are: only the name moves."""
    plain = t.plain
    k = len(plain) - len(plain.lstrip(TREE_CHARS))
    if width - k < 8:
        k = 0
    head, body = t[:k], t[k:]
    loop = body + Text("   ·   ", style="dim") + body
    period = len(body.plain) + 7
    off = offset % period
    return head + loop[off:off + width - k]


def bar_text(frac, width: int, state: str, now: float | None = None) -> Text:
    t = Text()
    for seg, style in MS.bar_segments(frac, width, state, now):
        t.append(seg, style=style)
    return t


def eta_cell(e: dict) -> str:
    """The ETA column: the central estimate ('≥' when steps that were not declared may follow)."""
    return ("≥" + fmt_duration(e["lo"])) if e.get("partial") else fmt_duration(e["s"])


def bar_line(head: Text, frac, state: str, tail: Text, width: int, now: float, min_bar: int = 4,
             head_floor: int = 14) -> Text:
    """One line of at most *width* cells: *head*, a bar filling the room left, *tail*. When the
    room is short the head is cut in its middle (down to *head_floor* cells), then the end of the
    tail; it never wraps."""
    room = width - len(head.plain) - len(tail.plain)
    if room < min_bar and len(head.plain) > head_floor:
        head = fit_middle(head, max(head_floor, len(head.plain) - (min_bar - room)))
        room = width - len(head.plain) - len(tail.plain)
    if room < min_bar:
        tail = tail.copy()
        tail.truncate(max(1, width - len(head.plain) - min_bar), overflow="ellipsis")
        room = width - len(head.plain) - len(tail.plain)
    t = head.copy()
    t.append_text(bar_text(frac, max(1, min(room, width - len(head.plain) - 1)), state, now))
    t.append_text(tail)
    t.truncate(width, overflow="ellipsis")
    t.no_wrap = True
    return t


STEP_LINES = 12  # with more steps than this, the details list the running ones and count the rest


def milestone_lines(pg: dict, state: str, width: int, now: float, running: bool) -> list[Text]:
    """The details' step lines: a mark, the name, a bar, the percentage, the count and, for a step
    under way, its own estimate. A parallel job with many steps lists the running ones and counts
    the others."""
    from . import forecast

    ms = pg["milestones"]
    per = forecast.steps(pg, now) if running and not pg.get("flow") else {}
    shown = ms
    if len(ms) > STEP_LINES and pg.get("parallel"):
        shown = [m for m in ms if m["current"]] or ms[-STEP_LINES:]
    nw = min(max(len(m["name"] or "-") for m in shown), max(8, width // 3))
    out = []
    for m in shown:
        head = Text("  ")
        if m["current"]:
            head.append("▸ ", style="bold " + MS.STYLE.get(m["state"], ""))
        elif m["closed"] or m["state"] == S.SUCCEEDED:
            head.append("✓ ", style=MS.STYLE["succeeded"])
        else:
            head.append("  ")
        name = fit_middle(Text(m["name"] or "-", style="bold" if m["current"] else ""), nw)
        head.append_text(name)
        head.append(" " * (nw - len(name.plain) + 1))
        tail = Text(f" {m['fraction'] * 100:3.0f}%" if m["fraction"] is not None else "    ·")
        if m["count"]:
            tail.append(f" {m['count']}", style="dim")
        if m["short"]:
            tail.append(" moved on", style="dim italic")
        elif m["name"] in per:
            tail.append(f" {forecast.text(per[m['name']], fmt_duration)}", style="dim")
        elif m["current"] and pg.get("parallel") and forecast.quiet(m, pg.get("last_t")):
            tail.append(" quiet", style="dim italic")
        out.append(bar_line(head, m["fraction"], "cancelled" if m["short"] else m["state"], tail, width, now))
    if shown is not ms:
        done = sum(1 for m in ms if m["state"] == S.SUCCEEDED or m["closed"])
        waiting = sum(1 for m in ms if m not in shown and m["state"] == "waiting")
        other = len(ms) - len(shown) - done - waiting
        t = Text("  ")
        t.append(f"✓ {done} done", style=MS.STYLE["succeeded"])
        t.append(f" · {waiting} waiting" + (f" · {other} other" if other > 0 else ""), style="dim")
        out.append(t)
    return out


def progress_cell(pg: dict, state: str, now: float) -> Text:
    """Table cell: a coloured bar, the percentage, and the current milestone with its count."""
    f = pg["fraction"]
    t = bar_text(f, 12, state, now)
    other = MS.primary_text(pg, now, state not in S.TERMINAL)
    if other:  # a state, a cycle count or a gauge: no percentage to show
        t.append(" " + other, style="bold" if state in S.LAUNCHED else "")
        t.truncate(PROG_W, overflow="ellipsis")
        return t
    t.append(f" {f * 100:3.0f}%" if f is not None else "    …",
             style="bold" if state in S.LAUNCHED else "")
    cur = next((m for m in pg["milestones"] if m["current"]), None)
    if cur and state not in S.TERMINAL:
        bits = " ".join(x for x in ((cur["name"] if len(pg["milestones"]) > 1 or pg.get("flow") is False else ""),
                                     cur["count"]) if x)
        if pg.get("flow") or pg.get("parallel"):  # several under way: how many are done
            done = sum(1 for m in pg["milestones"] if m["state"] == S.SUCCEEDED)
            bits = f"{done}/{len(pg['milestones'])}" + (" done" if pg.get("parallel") else "")
        if bits:
            t.append(" " + bits, style="dim")
    elif pg.get("flow") and state in S.TERMINAL:
        done = sum(1 for m in pg["milestones"] if m["state"] == S.SUCCEEDED)
        t.append(f" {done}/{len(pg['milestones'])}", style="dim")
    best = MS.best_text(pg)
    if best:
        t.append(" · " + best, style="dim")
    t.truncate(PROG_W, overflow="ellipsis")
    return t


def dot(state: str | None) -> Text:
    if state is None:
        return Text(" ")
    return Text("●", style=STATE_STYLE.get(state, "white"))


# Sorting: the order of states when sorting by STATE (most urgent first).
STATE_RANK = {s: i for i, s in enumerate((
    S.RUNNING, S.STARTING, S.STOPPING, S.RUNNING_UNSUPERVISED, S.WAITING, S.FAILED, S.FAILED_TO_START,
    S.TIMED_OUT, S.LOST, S.UNKNOWN, S.DEPENDENCY_FAILED, S.CANCELLED, S.SKIPPED, S.SUCCEEDED))}


def _mean(values: list) -> float:
    return sum(values) / len(values)


# How a project or scope row combines its jobs' values when siblings are sorted.
GROUP_SORT = {"id": max, "state": min, "progress": _mean, "eta": max, "elapsed": max, "cpu_pct": sum,
              "mem": sum, "cpu": sum, "started": max}


def sort_nodes(nodes: list, value, reverse: bool) -> list:
    """Sort by `value(node)`; reverse flips the order, and nodes without a value always go last.

    The sort is stable, so equal values keep the default order."""
    vals = [(n, value(n)) for n in nodes]
    present = [x for x in vals if x[1] is not None]
    present.sort(key=lambda x: x[1], reverse=reverse)
    return [n for n, _ in present] + [n for n, v in vals if v is None]


@dataclass
class Node:
    key: str
    kind: str  # project | scope | flow | job
    label: str
    row: dict | None = None
    children: list = field(default_factory=list)
    project: str = ""
    scope: str = ""


# --------------------------------------------------------------------------- splitters


# Selected text: light text on a mid blue, readable whatever the log's own colours (a selection
# that only tints the background can leave white text on a near-white one).
SELECTION = Style(color="#ffffff", bgcolor="#2f5f9a")


class LogView(RichLog):
    """The job's log, with mouse selection of text (Textual 2.0 and later): drag to select, Ctrl+C
    copies. RichLog cannot be selected from by itself."""

    ALLOW_SELECT = True

    def get_selection(self, selection):
        return selection.extract("\n".join(s.text for s in self.lines)), "\n"

    def selection_updated(self, selection) -> None:
        self._line_cache.clear()
        self.refresh()

    def _render_line(self, y: int, scroll_x: int, width: int) -> Strip:
        if y >= len(self.lines):
            return Strip.blank(width, self.rich_style)
        sel = getattr(self, "text_selection", None)
        key = (y + self._start_line, scroll_x, width, self._widest_line_width)
        if sel is None and key in self._line_cache:
            return self._line_cache[key]
        strip = self.lines[y]
        span = sel.get_span(y) if sel is not None else None
        if span is not None:
            n = strip.cell_length
            start, end = span[0], (n if span[1] == -1 else min(span[1], n))
            if start < end:
                before, mid, after = strip.divide([start, end, n])
                style = SELECTION
                strip = Strip.join([before, Strip(Segment.apply_style(mid, post_style=style)), after])
        line = strip.crop_extend(scroll_x, scroll_x + width, self.rich_style)
        if hasattr(line, "apply_offsets"):  # lets the mouse map to text (Textual 2.0+)
            line = line.apply_offsets(scroll_x, y)
        if sel is None:
            self._line_cache[key] = line
        return line


class Splitter(Widget):
    """A one-cell bar between two panes; dragging it with the mouse resizes them.

    `axis` "rows" splits panes stacked vertically (the bar is a row), "cols" panes side by side.
    The splitter only reports where the mouse is; the app decides the sizes and their limits."""

    DEFAULT_CSS = """
    Splitter { background: $panel; color: $text-muted; }
    Splitter.rows { height: 1; width: 100%; content-align: center middle; }
    Splitter.cols { width: 1; height: 100%; content-align: center middle; }
    Splitter:hover, Splitter.dragging { background: $accent; color: $text; }
    """

    class Dragged(Message):
        """The mouse moved while dragging: screen coordinates."""

        def __init__(self, splitter: Splitter, x: int, y: int):
            super().__init__()
            self.splitter = splitter
            self.x = x
            self.y = y

    def __init__(self, axis: str, id: str | None = None):
        super().__init__(id=id, classes=axis)
        self.axis = axis
        self.dragging = False

    def render(self) -> str:
        return "╍╍╍" if self.axis == "rows" else "⋮"

    def on_mouse_down(self, event: events.MouseDown) -> None:
        if event.button == 1:
            self.dragging = True
            self.add_class("dragging")
            self.capture_mouse()
            event.stop()

    def on_mouse_move(self, event: events.MouseMove) -> None:
        if self.dragging:
            self.post_message(self.Dragged(self, event.screen_x, event.screen_y))
            event.stop()

    def on_mouse_up(self, event: events.MouseUp) -> None:
        if self.dragging:
            self.release_mouse()
            event.stop()
        self._end()

    def on_mouse_release(self, event: events.MouseRelease) -> None:
        self._end()

    def _end(self) -> None:
        self.dragging = False
        self.remove_class("dragging")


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


class Recap(ModalScreen[None]):
    """While you were away: what ended since the panel was last open, and what is running.
    Any key closes it."""

    SHOWN = 8
    DEFAULT_CSS = """
    Recap { align: center middle; }
    #recap { width: 90%; max-width: 120; height: auto; border: thick $primary; background: $surface; padding: 1 2; }
    #recap_title { width: 100%; text-align: center; text-style: bold; padding-bottom: 1; }
    #recap_cols { height: auto; }
    .recap_col { width: 1fr; height: auto; padding: 0 1; }
    .recap_col.ok { border-left: tall $success; }
    .recap_col.bad { border-left: tall $error; }
    .recap_col.run { border-left: tall $primary; }
    #recap_hint { width: 100%; text-align: center; color: $text-muted; padding-top: 1; }
    """

    def __init__(self, s: dict, since_text: str):
        super().__init__()
        self.s = s
        self.since_text = since_text

    def _column(self, title: str, style: str, items: list) -> Text:
        t = Text()
        t.append(f"{title} ({len(items)})\n", style=f"bold {style}")  # only the heading is coloured
        for it in items[:self.SHOWN]:
            name = fit_middle(Text(it["label"]), 34)
            t.append_text(name)
            if it["state"] not in (S.SUCCEEDED, S.RUNNING):
                t.append(f"  {it['state']}", style="dim")
            t.append("\n")
        if len(items) > self.SHOWN:
            t.append(f"…and {len(items) - self.SHOWN} more\n", style="dim italic")
        if not items:
            t.append("none\n", style="dim")
        return t

    def compose(self) -> ComposeResult:
        with Vertical(id="recap"):
            yield Label(f"While you were away (since {self.since_text})", id="recap_title")
            with Horizontal(id="recap_cols"):
                yield Static(self._column("✅ Completed", "green", self.s["succeeded"]), classes="recap_col ok")
                yield Static(self._column("❌ Failed or stopped", "red", self.s["failed"]), classes="recap_col bad")
                yield Static(self._column("🔵 Running", "dodger_blue1", self.s["running"]), classes="recap_col run")
            yield Label("any key closes  ·  nodus recap prints this", id="recap_hint")

    def on_key(self, event: events.Key) -> None:
        event.stop()
        self.dismiss(None)

    def on_click(self, event: events.Click) -> None:
        self.dismiss(None)


# --------------------------------------------------------------------------- views: stats, stores

VIEWS = (("1", "Jobs"), ("2", "Stats"), ("3", "Stores"))


def view_strip(current: str) -> Text:
    t = Text()
    for key, name in VIEWS:
        style = "bold reverse" if name == current else "dim"
        t.append(f" {key} {name} ", style=style)
        t.append(" ")
    return t


class InfoView(Screen):
    """A full-screen view beside the jobs table: 1 returns to it, 2 and 3 switch views."""

    NAME = ""
    EVERY = 5.0
    BINDINGS = [Binding("1,escape", "app.view('Jobs')", "Jobs"), Binding("2", "app.view('Stats')", "Stats"),
                Binding("3", "app.view('Stores')", "Stores"), Binding("q", "app.quit", "Quit")]
    DEFAULT_CSS = """
    InfoView #view_strip { height: 1; padding: 0 1; }
    InfoView #view_hint { height: 1; padding: 0 1; color: $text-muted; }
    InfoView #view_body { padding: 1 2; }
    """

    def compose(self) -> ComposeResult:
        yield Header()
        yield Static(view_strip(self.NAME), id="view_strip")
        yield Static(self.hint(), id="view_hint")
        with VerticalScroll():
            yield Static("", id="view_body")
        yield Footer()

    def hint(self) -> str:
        return ""

    def on_mount(self) -> None:
        self.redraw()
        self.set_interval(self.EVERY, self.redraw)

    def redraw(self) -> None:
        try:
            body = self.body()
        except Exception as e:  # noqa: BLE001 - a view never takes the panel down
            body = Text(f"could not read: {e}", style="red")
        self.query_one("#view_hint", Static).update(self.hint())
        self.query_one("#view_body", Static).update(body)

    def body(self) -> Text:
        return Text("")


class StatsView(InfoView):
    """Histograms of finished jobs: m changes the metric, g the grouping."""

    NAME = "Stats"
    EVERY = 10.0
    BINDINGS = InfoView.BINDINGS + [Binding("m", "next_metric", "Metric"), Binding("g", "next_group", "Group by")]
    GROUPS = ("project", "tag", "name", "day", "all")

    def __init__(self, store, project: str | None = None):
        super().__init__()
        from . import histograms as HG

        self.store, self.project = store, project
        self.metrics = list(HG.METRICS)
        self.metric, self.group = "outcome", "project"

    def hint(self) -> str:
        return (f"m: metric ({self.metric})  ·  g: group by ({self.group})  ·  "
                "the same as: nodus stats --hist " + f"{self.metric} --by {self.group}")

    def body(self) -> Text:
        from . import histograms as HG

        rep = HG.report(self.store, self.metric, by=self.group, project=self.project)
        return Text.from_ansi(HG.render(rep, color=True))

    def action_next_metric(self) -> None:
        self.metric = self.metrics[(self.metrics.index(self.metric) + 1) % len(self.metrics)]
        self.redraw()

    def action_next_group(self) -> None:
        self.group = self.GROUPS[(self.GROUPS.index(self.group) + 1) % len(self.GROUPS)]
        self.redraw()


class StoresView(InfoView):
    """The stores used from the command line, the panel's first, with their projects."""

    NAME = "Stores"
    EVERY = 15.0

    def __init__(self, store):
        super().__init__()
        self.store = store

    def hint(self) -> str:
        return "the stores you have used (nodus stores --projects); open another with: nodus --home PATH"

    def body(self) -> Text:
        from . import stores as R

        known = R.known()
        known.setdefault(self.store.home, {})
        t = Text()
        for path in sorted(known, key=lambda p: (p != self.store.home, -(known[p].get("last") or 0))):
            info = R.describe(path)
            here = path == self.store.home
            t.append(("▶ " if here else "  ") + tilde(path), style="bold" if here else "")
            if not info["exists"]:
                t.append("  (gone)\n", style="dim")
                continue
            if "error" in info:
                t.append(f"  ({info['error']})\n", style="red")
                continue
            active = sum(info["states"].get(s, 0) for s in S.ACTIVE)
            t.append(f"  {info['jobs']} jobs, {active} active", style="dim")
            last = known[path].get("last")
            t.append(f", used {cli.fmt_time(last)}\n" if last else "\n", style="dim")
            for name, p in info["projects"].items():
                t.append(f"      {name:<28}", style="cyan")
                t.append(f"{p['jobs']:>7} jobs  {p['active']:>4} active  {p['archived']:>6} archived\n")
            t.append("\n")
        return t


# --------------------------------------------------------------------------- app


class NodusApp(App):
    TITLE = "nodus"
    CSS = """
    Screen .screen--selection { background: #2f5f9a; color: #ffffff; }
    #top { height: 55%; border: round $primary; border-title-align: left; }
    #bottom { height: 1fr; }
    #details_box { width: 35%; border: round $primary; border-title-align: left; }
    #right { width: 1fr; border: round $primary; border-title-align: left; }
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
        Binding("v", "toggle_view", "Tree/Flat"),
        Binding("s", "sort_next", "Sort", show=False),
        Binding("S", "sort_reverse", "Reverse sort", show=False),
        Binding("o", "sort_default", "Default order", show=False),
        Binding("K", "resize_rows(-2)", "Smaller jobs table", show=False),
        Binding("J", "resize_rows(2)", "Larger jobs table", show=False),
        Binding("H", "resize_cols(-4)", "Narrower details", show=False),
        Binding("L", "resize_cols(4)", "Wider details", show=False),
        Binding("equals_sign", "reset_layout", "Default layout", show=False),
        Binding("f", "toggle_follow", "Follow", show=False),
        Binding("t", "tick", "Tick", show=False),
        Binding("b", "toggle_bell", "Bell on job end", show=False),
        Binding("c", "copy_ref", "Copy reference", show=False),
        Binding("C", "copy_log_path", "Copy log path", show=False),
        Binding("2", "view('Stats')", "Stats"),
        Binding("3", "view('Stores')", "Stores"),
        Binding("right_square_bracket", "priority(1)", "Priority +", show=False),
        Binding("left_square_bracket", "priority(-1)", "Priority -", show=False),
    ]

    COLUMNS = (("", "dot", 1), ("ID", "id", 6), ("NAME", "name", 34), ("STATE", "state", 18),
               ("PROGRESS", "progress", PROG_W), ("ETA", "eta", 7), ("ELAPSED", "elapsed", 9), ("CPU%", "cpu_pct", 6), ("MEM", "mem", 7), ("CPU", "cpu", 8),
               ("STARTED", "started", 11), ("COMMAND", "cmd", None))
    SORTABLE = tuple(c[1] for c in COLUMNS if c[1] != "dot")
    NAME_W, FLAT_NAME_MAX = 34, 72
    MIN_TOP, MIN_BOTTOM, MIN_DETAILS, MIN_RIGHT = 5, 5, 20, 24

    def __init__(self, store, project: str | None = None, interval: float = 1.0, active_only: bool = False,
                 max_jobs: int = 2000, read_only: bool = False, no_logs: bool = False, bell: bool = False,
                 recap: bool = False):
        super().__init__()
        from . import policy

        self.read_only = read_only or policy.read_only()  # never admits, cancels, reruns or changes anything
        self.no_logs = no_logs or policy.no_logs()  # never opens a job's output
        self.store = store
        self.project_filter = project
        self.interval = interval
        self.bell_on_end = bell
        self.show_recap = recap
        self.bell_since = time.time()  # jobs that end after this ring the bell (when it is on)
        self.active_only = active_only
        self.max_jobs = max_jobs
        self.search = ""
        self.folded: dict[str, bool] = {}
        self.nodes: dict[str, Node] = {}
        self.row_keys: list[str] = []
        self.row_cells: dict[str, tuple] = {}
        self.selected: str | None = None
        self.row_pg: dict[int, dict] = {}  # progress of each job row, as last drawn (for its step rows)
        self.rates = M.RateTracker()
        self.progress = MS.Reader()
        self.stall_after: dict[int, float | None] = {}  # --stall-after per job (specs never change)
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
        # View, for this session: tree or flat list, the sort (column key, reversed) or None for the
        # default order, and pane sizes set by dragging a splitter or by key (None: the CSS default).
        self.flat = False
        self.sort: tuple[str, bool] | None = None
        self.parents: dict[str, str] = {}
        self.name_width = self.NAME_W
        self.full_names: dict[str, Text] = {}
        self.marquee_key: str | None = None
        self.marquee_off = 0
        self.shown_columns: tuple = ()
        self.top_rows: int | None = None
        self.details_cols: int | None = None
        cli.FORCE_COLOR = True

    # ------------------------------------------------------------------ layout
    def compose(self) -> ComposeResult:
        yield Header(show_clock=True)
        with Vertical(id="top"):
            yield Input(placeholder="filter: id, name, command, project, state…  (Enter: keep, Esc: clear)", id="search")
            yield DataTable(id="jobs", cursor_type="row", zebra_stripes=True)
        yield Splitter("rows", id="split_rows")
        with Horizontal(id="bottom"):
            with Vertical(id="details_box"):
                yield Static("", id="details")
            yield Splitter("cols", id="split_cols")
            with Vertical(id="right"):
                with TabbedContent(id="tabs", initial="log"):
                    with TabPane("Log", id="log"):
                        yield Static("No job selected.", id="logpath")
                        yield LogView(id="logview", highlight=False, markup=False, wrap=False, auto_scroll=True,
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
        self.setup_columns()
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
        if self.show_recap:
            self._recap()
        self._refresh_timers = [self.set_interval(self.interval, self.refresh_all),
                                self.set_interval(0.5, self.refresh_log),
                                self.set_interval(MARQUEE_STEP, self.marquee_step)]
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
        self.parents = {c.key: n.key for n in nodes.values() for c in n.children}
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
        if self.flat:
            return self._flat_rows(roots)
        memo: dict = {}
        out: list[tuple[str, tuple]] = []
        order = self._orderer()

        def walk(n: Node, prefix: str, last: bool, depth: int):
            if not self._visible(n, memo):
                return
            kids = order([c for c in n.children if self._visible(c, memo)])
            folded = self._is_folded(n)
            arrow = ("▸ " if folded else "▾ ") if kids else "  "
            branch = "" if depth == 0 else ("└─" if last else "├─")
            out.append((n.key, self.cells(n, prefix + branch + arrow, folded, kids)))
            if folded:
                return
            child_prefix = prefix + ("" if depth == 0 else ("  " if last else "│ "))
            out.extend(self.step_rows(n, child_prefix + ("" if kids else "  "), bool(kids)))
            for i, c in enumerate(kids):
                walk(c, child_prefix, i == len(kids) - 1, depth + 1)

        roots = order([r for r in roots if self._visible(r, memo)])
        for i, r in enumerate(roots):
            walk(r, "", i == len(roots) - 1, 0)
        self.name_width = self.NAME_W
        return out

    def _flat_rows(self, roots: list[Node]) -> list[tuple[str, tuple]]:
        """One row per job (flows and their tasks too), named by its full reference; newest first."""
        jobs: list[Node] = []

        def walk(n: Node):
            if self._matches(n):
                jobs.append(n)
            for c in n.children:
                walk(c)

        for r in roots:
            walk(r)
        jobs.sort(key=lambda n: -n.row["id"])
        out = [(n.key, self.cells(n, "", False, [], label=self._ref(n))) for n in self._orderer()(jobs)]
        self.name_width = min(self.FLAT_NAME_MAX, max([self.NAME_W] + [len(c[2]) + 1 for _, c in out]))
        return out

    def _ref(self, n: Node) -> str:
        """The job's absolute reference, as `store.ref_of` gives it, from the rows already read."""
        r = n.row
        if r["parent"] is not None:
            f = self.nodes.get(f"j:{r['parent']}")
            if f is not None and f.row["name"]:
                return self.store.path(f.row["project"], f.row["scope"], f.row["name"] + "/" + (r["key"] or str(r["id"])))
            return f"{r['parent']}/{r['key']}"
        return self.store.path(r["project"], r["scope"], r["name"]) if r["name"] else str(r["id"])

    # ------------------------------------------------------------------ sorting
    def _orderer(self):
        """A function that puts a list of sibling nodes in the chosen order (identity by default)."""
        if self.sort is None:
            return lambda nodes: nodes
        col, rev = self.sort
        now = time.time()
        memo: dict[str, object] = {}

        def value(n: Node):
            if n.key not in memo:
                memo[n.key] = self._sort_value(n, col, now) if n.row is not None else self._group_value(n, col, now, memo)
            return memo[n.key]

        return lambda nodes: sort_nodes(nodes, value, rev)

    def _group_value(self, n: Node, col: str, now: float, memo: dict):
        """A project's or scope's value: its name, or its jobs' values combined (GROUP_SORT)."""
        if col == "name":
            return n.label.lower()
        combine = GROUP_SORT.get(col)
        if combine is None:
            return None
        vals: list = []

        def walk(x: Node):
            for c in x.children:
                if c.row is not None and c.kind == "job":
                    if c.key not in memo:
                        memo[c.key] = self._sort_value(c, col, now)
                    if memo[c.key] is not None:
                        vals.append(memo[c.key])
                walk(c)

        walk(n)
        return combine(vals) if vals else None

    def _sort_value(self, n: Node, col: str, now: float):
        """The real value behind a job's cell (numbers, times, bytes), or None when the cell is empty."""
        r = n.row
        st = r["state"]
        if col == "id":
            return r["id"]
        if col == "name":
            return (self._ref(n) if self.flat else n.label or "").lower()
        if col == "state":
            return STATE_RANK.get(st, len(STATE_RANK))
        if col == "progress":
            pg = self._progress(r)
            return pg["fraction"] if pg else None
        if col == "eta":
            pg = self._progress(r)
            if pg:
                if st == S.SUCCEEDED:
                    return 0.0
                e = MS.eta_of(pg, st, now)
                return e["s"] if e else None
            if st == S.WAITING and n.kind != "flow":
                return MS.start_eta(self.store, r["id"], now, self.progress) or None
            return None
        if col == "elapsed":
            return (r["ended"] or now) - r["started"] if r["started"] else None
        if col == "started":
            return r["started"]
        if col == "cmd":
            return cli._one_line(r["cmd"]).lower() if r["cmd"] else None
        lv = self._usage(n)
        if col == "cpu_pct":
            return lv.get("cpu_pct")
        if col == "mem":
            return lv.get("mem_bytes") or None
        if col == "cpu":
            return lv.get("cpu_s") if lv.get("cpu_s") is not None else r["cpu_s"]
        return None

    def _usage(self, n: Node) -> dict:
        """Live usage of a job; of a flow, its tasks' totals."""
        if n.kind == "flow":
            acc = self._agg(n, {"counts": {}, "cpu_pct": 0.0, "mem": 0, "cpu_s": 0.0}, flow=n.row["id"])
            return {"cpu_pct": acc["cpu_pct"] or None, "mem_bytes": acc["mem"]}
        return self.live.get(n.row["id"]) or {}

    def cells(self, n: Node, prefix: str, folded: bool, kids: list, label: str | None = None) -> tuple:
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
        name = Text(prefix) + Text(label or n.label or "-", style="bold" if n.kind == "flow" else "")
        if r["priority"]:
            name.append(f" p{r['priority']}", style="magenta")
        if n.kind == "flow":
            acc = self._agg(n, {"counts": {}, "cpu_pct": 0.0, "mem": 0, "cpu_s": 0.0}, flow=r["id"])
            name.append(f"  ({sum(acc['counts'].values())} tasks)", style="dim")
            lv = {"cpu_pct": acc["cpu_pct"], "mem_bytes": acc["mem"]}
        cpu_pct = lv.get("cpu_pct")
        label = S.wait_label(st, r["queue"])
        shown = Text(label, style="yellow italic") if label else state_text(st, bool(r["resolved"]))
        pg = self._progress(r)
        if st in S.LAUNCHED and n.kind != "flow":
            stalled = MS.stall(pg, self._stall_after(r["id"]), r["started"], now, True)
            if stalled:
                shown.append(f" · stalled {fmt_duration(stalled['silent_s'])}", style="yellow")
        prog, left = Text(""), Text("")
        if pg:
            prog = progress_cell(pg, st, now)
            self.row_pg[r["id"]] = pg
            e = MS.eta_of(pg, st, now) if n.kind != "flow" else None
            left = Text(eta_cell(e) if e else ("done" if st == S.SUCCEEDED else ""),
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

    def step_rows(self, n: Node, prefix: str, more: bool) -> list[tuple[str, tuple]]:
        """Rows under a running job whose steps run side by side: one per step under way, with its
        own bar and estimate, and no job number (they are not jobs). Keys: 'step:<job key>|<step>'."""
        r = n.row
        if r is None or n.kind == "flow" or r["state"] not in S.LAUNCHED:
            return []
        pg = self.row_pg.get(r["id"])
        if not pg or not pg.get("parallel"):
            return []
        from . import forecast

        now = time.time()
        live = [m for m in pg["milestones"] if m["current"]]
        if len(live) < 2:
            return []
        per = forecast.steps(pg, now)
        rows = []
        for i, m in enumerate(live):
            last = i == len(live) - 1 and not more
            name = Text(prefix + ("└─" if last else "├─") + "· ", style="dim")
            name.append(m["name"] or "-")
            prog = bar_text(m["fraction"], 12, m["state"], now)
            prog.append(f" {m['fraction'] * 100:3.0f}%" if m["fraction"] is not None else "    …")
            if m["count"]:
                prog.append(f" {m['count']}", style="dim")
            prog.truncate(PROG_W, overflow="ellipsis")
            e = per.get(m["name"])
            quiet = e is None and forecast.quiet(m, pg.get("last_t"))
            left = Text(eta_cell(e) if e else ("quiet" if quiet else ""), style="dim")
            rows.append((f"step:{n.key}|{m['name']}", (Text(" "), Text(""), name, Text("step", style="dim"),
                                                      prog, left) + tuple(Text("") for _ in range(6))))
        return rows

    def _stall_after(self, jid: int) -> float | None:
        """A job's --stall-after (its spec never changes, so it is read once)."""
        if jid not in self.stall_after:
            self.stall_after[jid] = MS.stall_after_of(self.store, jid)
        return self.stall_after[jid]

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
        self._ring_for_ended()
        self.sample_live()
        rows = self.flatten(self.build_tree())
        self.update_table(rows)
        self.update_header()
        self.update_panels()

    def _ring_for_ended(self) -> None:
        """With the bell on, ring once per refresh in which jobs ended, and say which."""
        now = time.time()
        if not self.bell_on_end:
            self.bell_since = now
            return
        q = "SELECT id FROM jobs WHERE kind='task' AND ended > ? AND ended <= ?"
        args: list = [self.bell_since, now]
        if self.project_filter:
            q += " AND project=?"
            args.append(self.project_filter)
        ended = [r["id"] for r in self.store.db.execute(q, args)]
        self.bell_since = now
        if ended:
            self.bell()
            names = ", ".join(self.store.label(j) for j in ended[:3]) + (f" and {len(ended) - 3} more" if len(ended) > 3 else "")
            self.notify(f"ended: {names}")

    def _recap(self) -> None:
        """Show what ended since the panel was last open (if it was, and anything did)."""
        from . import recap as RC

        since = RC.last_seen(self.store.home)
        RC.mark_seen(self.store.home)
        if since is None:
            return
        s = RC.summary(self.store, since, project=self.project_filter)
        if RC.worth_showing(s):
            self.push_screen(Recap(s, cli.fmt_time(since)))

    AWAY_S = 600.0  # the terminal lost focus this long: back, it shows what ended meanwhile

    def on_app_blur(self, event) -> None:
        self.blurred_at = time.time()

    def on_app_focus(self, event) -> None:
        """Back to the panel after a while in another window or tab: what ended meanwhile (the
        panel can stay open for days, so opening it is not the only time you come back)."""
        since, self.blurred_at = getattr(self, "blurred_at", None), None
        if since is None or time.time() - since < self.AWAY_S or isinstance(self.screen, ModalScreen):
            return
        from . import recap as RC

        s = RC.summary(self.store, since, project=self.project_filter)
        RC.mark_seen(self.store.home)
        if RC.worth_showing(s):
            self.push_screen(Recap(s, cli.fmt_time(since)))

    def action_view(self, name: str) -> None:
        """Switch between the jobs table (1), the stats (2) and the stores (3)."""
        if isinstance(self.screen, ModalScreen):
            return
        while isinstance(self.screen, InfoView):
            self.pop_screen()
        if name == "Stats":
            self.push_screen(StatsView(self.store, self.project_filter))
        elif name == "Stores":
            self.push_screen(StoresView(self.store))

    def action_copy_ref(self) -> None:
        """Copy the selected job's reference (what other commands accept) to the clipboard."""
        node = self.nodes.get(self.selected or "")
        if node is None or node.row is None:
            self.notify("select a job first", severity="warning")
            return
        ref = self._ref(node)
        self.copy_to_clipboard(ref)
        self.notify(f"copied {ref}  (to select other text: drag in the log or details; Ctrl+C copies it)")

    def action_copy_item(self, i: int) -> None:
        """Copy what a ⧉ in the details stands for (a path or a PID)."""
        targets = getattr(self, "copy_targets", [])
        if 0 <= i < len(targets):
            self.copy_to_clipboard(targets[i])
            self.notify(f"copied {targets[i]}")

    def action_copy_log_path(self) -> None:
        """Copy the path of the selected job's log (its latest attempt)."""
        node = self.nodes.get(self.selected or "")
        if node is None or node.row is None or not self.store.attempts(node.row["id"]):
            self.notify("select a job that has run", severity="warning")
            return
        from .jobfiles import log_path

        jid = node.row["id"]
        path = log_path(os.path.join(self.store.attempt_dir(jid, self.store.attempts(jid)[-1]), "output.log"))
        self.copy_to_clipboard(path)
        self.notify(f"copied {path}")

    def action_toggle_bell(self) -> None:
        self.bell_on_end = not self.bell_on_end
        self.bell_since = time.time()
        self.notify("bell on job end: " + ("on" if self.bell_on_end else "off"))

    def _columns(self) -> tuple:
        """The jobs table's columns as they should be shown: sort arrow, NAME's width in flat mode."""
        out = []
        for label, key, width in self.COLUMNS:
            if key == "name":
                width = self.name_width
            if self.sort and self.sort[0] == key:
                label += " ▼" if self.sort[1] else " ▲"
            out.append((label, key, width))
        return tuple(out)

    def setup_columns(self) -> None:
        """(Re)create the jobs table's columns when their labels or widths change; rows are re-added."""
        cols = self._columns()
        if cols == self.shown_columns:
            return
        t = self.query_one("#jobs", DataTable)
        t.clear(columns=True)
        for label, key, width in cols:
            t.add_column(label, key=key, width=width)
        self.shown_columns = cols
        self.row_keys = []
        self.row_cells = {}

    def update_table(self, rows: list[tuple[str, tuple]]) -> None:
        t = self.query_one("#jobs", DataTable)
        self.setup_columns()
        self.full_names = {k: cells[2] for k, cells in rows}
        rows = [(k, cells[:2] + (fit_middle(cells[2], self.name_width),) + cells[3:]) for k, cells in rows]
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
        self.marquee_key = None  # every cell is redrawn: the scrolling name starts again
        t.clear()
        for k, cells in rows:
            t.add_row(*cells, key=k)
        self.row_keys = keys
        self.row_cells = dict(rows)
        if sel in keys:
            t.move_cursor(row=keys.index(sel), animate=False)
        elif keys:
            t.move_cursor(row=min(t.cursor_row, len(keys) - 1), animate=False)

    def marquee_step(self) -> None:
        """Scroll the full name of the row under the mouse (else the cursor row) when it is too long
        for its column, and show it whole as a tooltip; put the previous one back."""
        if not self._live():
            return
        t = self.query_one("#jobs", DataTable)
        hover = t.hover_coordinate.row if t.is_mouse_over else None
        row = hover if hover is not None and 0 <= hover < len(self.row_keys) else t.cursor_row
        key = self.row_keys[row] if 0 <= row < len(self.row_keys) else None
        full = self.full_names.get(key) if key else None
        width = self.name_width
        if self.marquee_key not in (None, key) and self.marquee_key in self.row_cells:
            t.update_cell(self.marquee_key, "name", self.row_cells[self.marquee_key][2])
            self.marquee_key = None
        if full is None or len(full.plain) <= width:
            t.tooltip = None
            return
        t.tooltip = full.plain.strip() if hover is not None else None
        if key != self.marquee_key:
            self.marquee_key, self.marquee_off = key, -MARQUEE_PAUSE  # rest on the start first
        self.marquee_off += 1
        if self.marquee_off > 0:
            t.update_cell(key, "name", marquee(full, width, self.marquee_off - 1))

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
        mode += " · flat" * self.flat
        if self.sort:
            label = next(c[0] for c in self.COLUMNS if c[1] == self.sort[0])
            mode += f" · by {label.lower()}{' ↓' if self.sort[1] else ' ↑'}"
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

        self.copy_targets = []

        def line(label: str, value, style: str = "", copy: str | None = None):
            out.append(f"{label:<10} ", style="bold")  # always a space before the value
            out.append_text(value if isinstance(value, Text) else Text(str(value), style=style))
            if copy:  # a click on ⧉ copies it (a path, a PID)
                self.copy_targets.append(copy)
                out.append(" ⧉", style=Style(color="cyan", meta={"@click": f"app.copy_item({len(self.copy_targets) - 1})"}))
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
            line(S.wait_label(S.WAITING, n.row["queue"]).capitalize(), Text(n.row["queue"], style="yellow"))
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
                line("Condition", Text.from_ansi(cli.explain_condition(self.store, jid, spec["when"], lookup)))
            shim = self._shim(jid)
            if shim:
                line("PID", f"{shim['job']['pid']}  (supervisor {shim['shim']['pid']})", copy=str(shim["job"]["pid"]))
            atts = self.store.attempts(jid)
            if atts:
                intent = self._read(jid, atts[-1], "intent.json") or {}
                line("Attempt", f"{atts[-1]} of {len(atts)} · {intent.get('tier', '?')}"
                     + (f" · {intent['unit']}" if intent.get("unit") else ""))
                adir = self.store.attempt_dir(jid, atts[-1])
                pw = max(16, self.query_one("#details").size.width - 2 - 11 - 2)  # the label and ' ⧉'
                from .jobfiles import PACK, log_path

                for label, name in (("Log", "output.log"), ("Reports", "progress.jsonl"), ("Exit file", "exit.json")):
                    path = log_path(os.path.join(adir, name))
                    if os.path.exists(path):
                        line(label, fit_middle(Text(tilde(path), style="dim"), pw), copy=path)
                pack = os.path.join(self.store.job_dir(jid), PACK)
                if os.path.exists(pack):
                    line("Packed", fit_middle(Text(tilde(pack), style="dim"), pw), copy=pack)
                line("Files", fit_middle(Text(tilde(adir) + "/", style="dim"), pw), copy=adir)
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
        now = time.time()
        running = st["state"] in S.LAUNCHED
        sa = self._stall_after(jid) if running else None
        stalled = MS.stall(pg, sa, st.get("started"), now, running)
        if stalled:
            line("Stalled", Text(f"silent {fmt_duration(stalled['silent_s'])} (limit {fmt_duration(sa)}); "
                                 "still running, nothing was done to it", style="yellow"))
        if pg and pg.get("state"):
            s = pg["state"]
            t = Text(MS.state_text(s, now) if running else s["name"], style="bold")
            if s["count"] > 1:
                shown = [n for _, n in s["changes"][-5:]]
                t.append(f"  ({s['count']} states: " + ("… → " if s["count"] > len(shown) else "")
                         + " → ".join(shown) + ")", style="dim")
            line("State", t)
        if pg and pg.get("cycles"):
            line("Cycles", Text(MS.cycles_text(pg["cycles"], now)))
        for name, g in ((pg or {}).get("gauges") or {}).items():
            line("Gauge", Text(MS.gauge_text(name, g)).append(
                f"  (min {MS._num(g['min'])}, max {MS._num(g['max'])})", style="dim"))
        if pg and pg.get("metrics"):
            from . import metrics as MT

            sw = max(16, self.query_one("#details").size.width - 14)
            for name, m in pg["metrics"].items():
                style = "yellow" if m.get("plateau_since") is not None else ""
                line("Metric", Text(MT.text(name, m), style=style))
                if not m.get("hidden"):
                    line("", Text(MT.sparkline(m, sw), style=MS.STYLE["running"]))
        if not pg or not (pg["milestones"] or pg["fraction"] is not None or pg.get("checks")):
            return
        width = max(24, self.query_one("#details").size.width - 2)
        f = pg["fraction"]
        running = st["state"] in S.LAUNCHED
        tail = Text(f" {f * 100:3.0f}%" if f is not None else "    …", style="bold")
        est = MS.eta_of(pg, st["state"], now)
        if est:
            tail.append("  " + MS.eta_text(est), style="dim")
        line("Progress", bar_line(Text(), f, st["state"], tail, width - 11, now))
        if pg.get("message"):
            line("", fit_middle(Text(pg["message"], style="italic"), width - 11))
        ms = pg["milestones"]
        if len(ms) > 1 or (ms and ms[0]["name"]):
            for t in milestone_lines(pg, st["state"], width, now, running):
                out.append_text(t)
                out.append("\n")
        if pg.get("checks"):
            line("Checks", Text(MS.checks_line(pg["checks"])))
            style = {"passed": MS.STYLE["succeeded"], "failed": MS.STYLE.get("failed", "red"),
                     "skipped": "dim"}
            for c in pg["checks"]:
                t = Text("  ")
                t.append(MS.CHECK_MARK.get(c["result"], "?") + " ", style=style.get(c["result"], "yellow"))
                t.append(c["name"])
                if c["result"] not in MS.CHECK_MARK:
                    t.append(f" {c['result']}", style="dim")
                if c.get("message"):
                    t.append(f"  {c['message']}", style="dim italic")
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
                out.append_text(Text.from_ansi(cli.explain_condition(self.store, jid, spec["when"], lookup)))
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
        from .jobfiles import GZ, log_path, tail_bytes

        path = log_path(os.path.join(self.store.attempt_dir(jid, n), "output.log"))
        if path.endswith(GZ):  # a packed job: finished; read once
            if self.log_job != (jid, n):
                log.clear()
                self.log_job, self.log_partial, self.log_pos = (jid, n), b"", -1
                bar.update(Text(f"Log: {os.path.relpath(path, self.store.home)}  (packed)", no_wrap=True,
                                overflow="ellipsis"))
                try:
                    total, data = tail_bytes(path, LOG_TAIL_BYTES)
                except (OSError, EOFError):
                    return
                self.log_line = 0
                if total > len(data):  # only the tail: its first line is partial, and numbers start after
                    data = data.split(b"\n", 1)[-1]
                    log.write(Text(f"… {total - len(data):,} earlier bytes not shown (nodus logs {jid} for everything)",
                                   style="dim italic"))
                    self.log_line = None
                for raw in data.split(b"\n")[:-1] if data.endswith(b"\n") else data.split(b"\n"):
                    line = raw.decode(errors="replace").rsplit("\r", 1)[-1]
                    if self.log_line is None:
                        t = Text("       │ ", style="dim")
                    else:
                        self.log_line += 1
                        t = Text(f"{self.log_line:>6} │ ", style="dim")
                    t.append_text(Text.from_ansi(line))
                    log.write(t, scroll_end=self.follow)
            return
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
        if key.startswith("step:"):  # a step of a parallel job: its job's details
            key = key[5:].split("|", 1)[0]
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

    def on_data_table_header_selected(self, event: DataTable.HeaderSelected) -> None:
        if not self._live() or event.data_table.id != "jobs":
            return
        col = event.column_key.value
        self.sort_by("state" if col == "dot" else col)

    def on_splitter_dragged(self, event: Splitter.Dragged) -> None:
        if not self._live():
            return
        if event.splitter.axis == "rows":
            self.top_rows = event.y - self.query_one("#top").region.y
        else:
            self.details_cols = event.x - self.query_one("#details_box").region.x
        self.apply_layout()

    def on_resize(self, event: events.Resize) -> None:
        if self._live():
            self.call_after_refresh(self.apply_layout)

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

    # sorting and view
    def sort_by(self, col: str) -> None:
        """Sort by a column; the same column again reverses the order."""
        self.sort = (col, not self.sort[1]) if self.sort and self.sort[0] == col else (col, False)
        self.refresh_view()

    def action_sort_next(self) -> None:
        cols = self.SORTABLE
        i = cols.index(self.sort[0]) + 1 if self.sort else 0
        self.sort = (cols[i % len(cols)], False)
        self.refresh_view()

    def action_sort_reverse(self) -> None:
        if self.sort:
            self.sort = (self.sort[0], not self.sort[1])
            self.refresh_view()

    def action_sort_default(self) -> None:
        self.sort = None
        self.refresh_view()

    def action_toggle_view(self) -> None:
        """Tree <-> flat list, keeping the selected job (a group row selects its first job when flat)."""
        if not self._live():
            return
        self.flat = not self.flat
        sel = self.selected
        if not self.flat and sel in self.parents:  # unfold the job's ancestors so it stays visible
            k = sel
            while k in self.parents:
                k = self.parents[k]
                self.folded[k] = False
        rows = self.flatten(self.build_tree())
        if self.flat and sel and not sel.startswith("j:"):
            under = {f"j:{j}" for j in self._jobs_under(sel)}
            self.selected = next((k for k, _ in rows if k in under), sel)
        self.update_table(rows)
        self.update_header()
        if self.selected in self.row_keys:
            self.query_one("#jobs", DataTable).move_cursor(row=self.row_keys.index(self.selected), animate=False)

    # layout
    def apply_layout(self) -> None:
        """Set the panes to the chosen sizes, kept within the screen and the minimum sizes."""
        if not self._live():
            return
        top, bottom = self.query_one("#top"), self.query_one("#bottom")
        if self.top_rows is not None:
            room = top.outer_size.height + bottom.outer_size.height
            if room > 0:
                self.top_rows = max(self.MIN_TOP, min(self.top_rows, room - self.MIN_BOTTOM))
            top.styles.height = self.top_rows
        if self.details_cols is not None:
            room = bottom.size.width - 1  # the splitter takes a column
            if room > 0:
                self.details_cols = max(self.MIN_DETAILS, min(self.details_cols, room - self.MIN_RIGHT))
            self.query_one("#details_box").styles.width = self.details_cols

    def action_resize_rows(self, delta: int) -> None:
        if self._live():
            self.top_rows = (self.top_rows or self.query_one("#top").outer_size.height) + delta
            self.apply_layout()

    def action_resize_cols(self, delta: int) -> None:
        if self._live():
            self.details_cols = (self.details_cols or self.query_one("#details_box").outer_size.width) + delta
            self.apply_layout()

    def action_reset_layout(self) -> None:
        if self._live():
            self.top_rows = self.details_cols = None
            self.query_one("#top").styles.height = "55%"
            self.query_one("#details_box").styles.width = "35%"

    def get_system_commands(self, screen):
        """The command palette (ctrl+p) lists the view, sort and layout keys too."""
        yield from super().get_system_commands(screen)
        for title, help_, action in (
                ("Tree / flat list (v)", "Show jobs as a tree, or one row per job with its full reference",
                 self.action_toggle_view),
                ("Sort by the next column (s)", "Or click a column header; again to reverse", self.action_sort_next),
                ("Reverse the sort (S)", "Flip the current sort order", self.action_sort_reverse),
                ("Default order (o)", "Newest first, as the tree is built", self.action_sort_default),
                ("Larger jobs table (J)", "Move the border below the jobs table down; or drag it",
                 lambda: self.action_resize_rows(2)),
                ("Smaller jobs table (K)", "Move the border below the jobs table up; or drag it",
                 lambda: self.action_resize_rows(-2)),
                ("Wider details (L)", "Move the border between Details and the job tabs right; or drag it",
                 lambda: self.action_resize_cols(4)),
                ("Narrower details (H)", "Move the border between Details and the job tabs left; or drag it",
                 lambda: self.action_resize_cols(-4)),
                ("Default layout (=)", "Restore the panes' default sizes", self.action_reset_layout)):
            yield SystemCommand(title, help_, action)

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
        read_only: bool = False, no_logs: bool = False, bell: bool = False) -> int:
    from . import recap as RC

    NodusApp(store, project=project, interval=interval, active_only=active_only, read_only=read_only,
             no_logs=no_logs, bell=bell, recap=True).run()
    RC.mark_seen(store.home)  # what ended while it was open was seen
    return 0
