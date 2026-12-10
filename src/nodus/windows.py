"""Time windows: when a resource may be used. Pure functions over local time.

Forms (several windows = their union; no windows = always available)::

    daily 22:00-06:00          every day; a range that ends before it starts runs past midnight
    MO-FR 14:00-18:00          days: MO TU WE TH FR SA SU, as ranges (MO-FR) or lists (MO,WE,FR)
    SA,SU                      whole days
    14:00-18:00                = daily 14:00-18:00
    2026-12-24T08:00..2026-12-24T12:00    one dated interval (ISO 8601, seconds allowed)
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date, datetime, time as dtime, timedelta

DAYS = ("MO", "TU", "WE", "TH", "FR", "SA", "SU")
HORIZON_DAYS = 15  # how far ahead next_open() looks


class WindowError(ValueError):
    pass


@dataclass(frozen=True)
class Window:
    text: str
    days: frozenset = frozenset(range(7))  # weekday numbers, Monday = 0
    start: dtime | None = None  # None: whole day
    end: dtime | None = None
    absolute: tuple[float, float] | None = None  # epoch interval


def _hhmm(s: str) -> dtime:
    m = re.fullmatch(r"(\d{1,2}):(\d{2})", s)
    if not m or int(m.group(1)) > 24 or int(m.group(2)) > 59:
        raise WindowError(f"bad time {s!r} (use HH:MM)")
    h, mi = int(m.group(1)), int(m.group(2))
    return dtime(0, 0) if h == 24 else dtime(h, mi)


def _days(s: str) -> frozenset:
    s = s.upper()
    if s in ("DAILY", "*", "ALL"):
        return frozenset(range(7))
    if s in ("WEEKDAYS",):
        return frozenset(range(5))
    if s in ("WEEKENDS", "WEEKEND"):
        return frozenset({5, 6})
    out: set[int] = set()
    for part in s.split(","):
        if "-" in part:
            a, b = part.split("-", 1)
            if a not in DAYS or b not in DAYS:
                raise WindowError(f"bad day range {part!r} (days are {' '.join(DAYS)})")
            i, j = DAYS.index(a), DAYS.index(b)
            k = i
            while True:
                out.add(k)
                if k == j:
                    break
                k = (k + 1) % 7
        elif part in DAYS:
            out.add(DAYS.index(part))
        else:
            raise WindowError(f"bad day {part!r} (days are {' '.join(DAYS)}, or daily)")
    return frozenset(out)


def parse(text: str) -> Window:
    t = " ".join(text.strip().split())
    if not t:
        raise WindowError("empty window")
    if ".." in t:
        a, b = (x.strip() for x in t.split("..", 1))
        try:
            s, e = datetime.fromisoformat(a).timestamp(), datetime.fromisoformat(b).timestamp()
        except ValueError:
            raise WindowError(f"bad dated window {text!r} (use 2026-12-24T08:00..2026-12-24T12:00)") from None
        if e <= s:
            raise WindowError(f"window {text!r} ends before it starts")
        return Window(t, absolute=(s, e))
    parts = t.split(" ")
    if len(parts) > 2:
        raise WindowError(f"bad window {text!r} (e.g. 'MO-FR 14:00-18:00', 'daily 22:00-06:00', 'SA,SU')")
    days, rng = (parts[0], parts[1]) if len(parts) == 2 else ((None, parts[0]) if ":" in parts[0] else (parts[0], None))
    d = _days(days) if days else frozenset(range(7))
    if rng is None:
        return Window(t, d)
    if "-" not in rng:
        raise WindowError(f"bad time range {rng!r} (use HH:MM-HH:MM)")
    a, b = rng.split("-", 1)
    s, e = _hhmm(a), _hhmm(b)
    if s == e:
        raise WindowError(f"empty time range {rng!r}")
    return Window(t, d, s, e)


def parse_all(texts) -> list[Window]:
    return [parse(t) for t in texts or []]


def intervals(windows: list[Window], start: float, end: float) -> list[tuple[float, float]]:
    """Merged open intervals (epoch seconds) overlapping [start, end]."""
    out: list[tuple[float, float]] = []
    d0 = date.fromtimestamp(start) - timedelta(days=1)
    nd = (date.fromtimestamp(end) - d0).days + 1
    for w in windows:
        if w.absolute:
            out.append(w.absolute)
            continue
        for k in range(nd):
            day = d0 + timedelta(days=k)
            if day.weekday() not in w.days:
                continue
            if w.start is None:
                a = datetime.combine(day, dtime(0, 0))
                b = a + timedelta(days=1)
            else:
                a = datetime.combine(day, w.start)
                b = datetime.combine(day, w.end)
                if b <= a:
                    b += timedelta(days=1)
            out.append((a.timestamp(), b.timestamp()))
    out = sorted(iv for iv in out if iv[1] > start and iv[0] < end)
    merged: list[tuple[float, float]] = []
    for a, b in out:
        if merged and a <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(merged[-1][1], b))
        else:
            merged.append((a, b))
    return merged


def state(windows: list[Window], now: float) -> tuple[bool, float | None]:
    """(open, when it changes): open -> when the current window closes (None: never);
    closed -> when the next one opens (None: not within HORIZON_DAYS)."""
    if not windows:
        return True, None
    ivs = intervals(windows, now - 86400, now + HORIZON_DAYS * 86400)
    for a, b in ivs:
        if a <= now < b:
            # a window that runs to the horizon may continue: treat 'never' only for always-open
            return True, b
        if a > now:
            return False, a
    return False, None


def describe(when: float | None, now: float) -> str:
    if when is None:
        return "not within two weeks"
    dt = datetime.fromtimestamp(when)
    if dt.date() == datetime.fromtimestamp(now).date():
        return dt.strftime("%H:%M")
    if when - now < 7 * 86400:
        return dt.strftime("%a %H:%M")
    return dt.strftime("%Y-%m-%d %H:%M")
