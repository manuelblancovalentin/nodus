"""Small helpers shared by the nodus modules (not by the shim, which is self-contained)."""

from __future__ import annotations

import json
import os
import re
import time

from ._shim import write_json_atomic  # noqa: F401  (re-exported)


def _packed(path: str) -> bytes | None:
    """A job record that is not a plain file may be in its job's pack (``jobfiles``)."""
    from .jobfiles import packed_bytes

    return packed_bytes(path)


def read_json(path: str):
    try:
        with open(path) as f:
            return json.load(f)
    except FileNotFoundError:
        data = _packed(path)
        try:
            return None if data is None else json.loads(data)
        except ValueError:
            return None
    except (OSError, ValueError):
        # A torn or corrupt record is treated as missing; the reconciler then relies on
        # other evidence. Records are written atomically, so this should not happen.
        return None


def append_jsonl(path: str, obj: dict) -> None:
    line = (json.dumps(obj, sort_keys=True) + "\n").encode()
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
    try:
        os.write(fd, line)
        os.fsync(fd)
    finally:
        os.close(fd)


def read_jsonl(path: str) -> list[dict]:
    out = []
    try:
        with open(path) as f:
            lines = list(f)
    except FileNotFoundError:
        data = _packed(path)
        lines = data.decode(errors="replace").splitlines() if data is not None else []
    for line in lines:
        line = line.strip()
        if not line:
            continue
        try:
            out.append(json.loads(line))
        except ValueError:
            continue  # ignore a torn trailing line
    return out


_DUR = re.compile(r"(\d+(?:\.\d+)?)\s*([a-z]*)\s*,?\s*(?:and\s+)?")
_UNIT = {"": 1, "s": 1, "sec": 1, "secs": 1, "second": 1, "seconds": 1,
         "m": 60, "min": 60, "mins": 60, "minute": 60, "minutes": 60,
         "h": 3600, "hr": 3600, "hrs": 3600, "hour": 3600, "hours": 3600,
         "d": 86400, "day": 86400, "days": 86400, "w": 604800, "week": 604800, "weeks": 604800}
# Clock forms: [[H:]M:]S... as H:MM:SS or MM:SS, and Slurm's D-HH[:MM[:SS]]
_CLOCK = re.compile(r"(?:(\d+)-)?(\d+)(?::(\d{1,2}))?(?::(\d{1,2}(?:\.\d+)?))?")
DURATION_EXAMPLES = "90, 90s, 15m, 90min, 2h, 1.5h, 1h30m, 2 hours, 3d, 1 week, 01:30:00, 1-12:00:00"


def parse_duration(text: str) -> float:
    """A duration as a person writes it -> seconds. A bare number is seconds.

    '90' -> 90, '15m' / '15 min' -> 900, '1h30m' / '1 hour 30 minutes' -> 5400, '1.5h' -> 5400,
    '2d' / '2 days' -> 172800, '1w' -> 604800, '01:30:00' -> 5400, '05:30' -> 330 (M:SS),
    '1-12:00:00' (Slurm: days-hours:minutes:seconds) -> 129600."""
    s = text.strip().lower()
    bad = ValueError(f"invalid duration: {text!r} (examples: {DURATION_EXAMPLES})")
    if not s:
        raise bad
    if ":" in s or re.fullmatch(r"\d+-\d+", s):
        m = _CLOCK.fullmatch(s)
        if not m:
            raise bad
        d, a, b, c = m.groups()
        if d is not None:  # D-H, D-H:M, D-H:M:S
            total = int(d) * 86400 + int(a) * 3600 + int(b or 0) * 60 + float(c or 0)
        elif c is not None:  # H:M:S
            total = int(a) * 3600 + int(b) * 60 + float(c)
        else:  # M:S
            total = int(a) * 60 + int(b)
        if (b is not None and int(b) >= 60) or (c is not None and float(c) >= 60):
            raise bad
        return float(total)
    pos, total = 0, 0.0
    for m in _DUR.finditer(s):
        if m.start() != pos or m.end() == m.start():
            break
        unit = m.group(2)
        if unit not in _UNIT:
            raise bad
        total += float(m.group(1)) * _UNIT[unit]
        pos = m.end()
    if pos != len(s):
        raise bad
    return total


_SIZE = re.compile(r"(\d+(?:\.\d+)?)\s*([kmgtp]?)(i?b)?")
_SIZE_UNIT = {"": 1, "k": 1024, "m": 1024 ** 2, "g": 1024 ** 3, "t": 1024 ** 4, "p": 1024 ** 5}
SIZE_EXAMPLES = "8G, 8GB, 8GiB, 512M, 1.5T, 1073741824, 50%"


def parse_size(text) -> int | str:
    """A size as a person writes it -> bytes (multiples of 1024, as systemd, ulimit and free use),
    or a percentage of the machine's memory kept as text ('50%').

    '8G' / '8gb' / '8 GiB' -> 8589934592, '512M' -> 536870912, '1.5T', '4096' (bytes)."""
    if isinstance(text, bool):
        raise ValueError(f"invalid size: {text!r} (examples: {SIZE_EXAMPLES})")
    if isinstance(text, int):
        return text
    s = str(text).strip().lower()
    m = re.fullmatch(r"(\d+(?:\.\d+)?)\s*%", s)
    if m:
        if not 0 < float(m.group(1)) <= 100:
            raise ValueError(f"invalid size: {text!r}: a percentage is above 0 and at most 100")
        return f"{float(m.group(1)):g}%"
    m = _SIZE.fullmatch(s)
    if not m or (m.group(3) and m.group(3) == "ib" and not m.group(2)):
        raise ValueError(f"invalid size: {text!r} (examples: {SIZE_EXAMPLES})")
    return int(float(m.group(1)) * _SIZE_UNIT[m.group(2)])


def fmt_size(n: int | float | str | None) -> str:
    """8589934592 -> '8 GiB', 1610612736 -> '1.5 GiB'; a percentage stays as it is."""
    if n is None:
        return "-"
    if isinstance(n, str):
        return n
    for unit, k in (("PiB", 5), ("TiB", 4), ("GiB", 3), ("MiB", 2), ("KiB", 1)):
        if n >= 1024 ** k:
            return f"{n / 1024 ** k:.4g} {unit}"
    return f"{int(n)} B"


def fmt_duration(seconds: float | None) -> str:
    if seconds is None:
        return "-"
    s = int(round(seconds))
    if s < 60:
        return f"{seconds:.1f}s" if seconds < 10 else f"{s}s"
    m, s = divmod(s, 60)
    if m < 60:
        return f"{m}m{s:02d}s"
    h, m = divmod(m, 60)
    if h < 48:
        return f"{h}h{m:02d}m"
    d, h = divmod(h, 24)
    return f"{d}d{h:02d}h"


def fmt_time(ts: float | None) -> str:
    if ts is None:
        return "-"
    return time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(ts))


def fs_type(path: str) -> str:
    """Filesystem type of *path* from /proc/self/mountinfo (longest mount-point prefix)."""
    path = os.path.realpath(path)
    while not os.path.exists(path):
        path = os.path.dirname(path)
    best, best_type = "", "unknown"
    try:
        with open("/proc/self/mountinfo") as f:
            for line in f:
                left, _, right = line.partition(" - ")
                mnt = left.split()[4].replace("\\040", " ")
                if (path == mnt or path.startswith(mnt.rstrip("/") + "/")) and len(mnt) >= len(best):
                    best, best_type = mnt, right.split()[0]
    except OSError:
        pass
    return best_type


NETWORK_FS = frozenset(
    {"nfs", "nfs4", "cifs", "smb3", "smbfs", "lustre", "gpfs", "fuse.sshfs", "ceph", "fuse.ceph",
     "beegfs", "glusterfs", "fuse.glusterfs", "afs", "9p", "fuse.gcsfuse"}
)


def is_network_fs(path: str) -> bool:
    return fs_type(path) in NETWORK_FS
