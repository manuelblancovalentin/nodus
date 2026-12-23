"""Packed jobs: an archived job's records in one zip, its logs gzipped (fewer, smaller files).

A job's directory holds about nine small files and its logs. Once a job has been archived for a
while (``nodus archive --pack``, or the store's ``pack_after`` policy), packing leaves::

    jobs/<id>/public.json                       unchanged; also gains "frozen": the blinded view's
                                                numbers, so that view opens nothing else
    jobs/<id>/meta.zip                          spec.json, events.jsonl, attempts/N/*.json
    jobs/<id>/attempts/<n>/output.log.gz        the log
    jobs/<id>/attempts/<n>/progress.jsonl.gz    the progress reports (and any other non-JSON file)

The files stay the truth: the index is rebuilt from them as before. Logs are kept out of the zip
so that ``--no-logs`` and the blinded view open only what they may.

Reading needs nothing from callers: ``util.read_json``/``read_jsonl`` fall back to the job's
``meta.zip`` when a record is not there as a plain file, and log readers ask ``log_path`` (the
plain file, else its ``.gz``) and open with ``open_log``. A plain file always wins over a packed
one, which is what makes both directions safe to interrupt: packing writes and verifies the pack
before removing anything, unpacking writes every plain file before removing the pack. Running
either again finishes the job. Any write to a packed job (an event, a new attempt) unpacks it
first (``Store.add_event``, ``Store.new_attempt``).
"""

from __future__ import annotations

import gzip
import hashlib
import io
import json
import os
import shutil
import zipfile

PACK = "meta.zip"
GZ = ".gz"
KEEP = ("public.json",)  # never packed: the blinded view reads it


def job_dir_of(path: str) -> tuple[str, str] | None:
    """(job directory, path inside it) for a path under ``<store>/jobs/<id>/``, else None."""
    parts = os.path.normpath(path).split(os.sep)
    for i in range(len(parts) - 2, 0, -1):
        if parts[i - 1] == "jobs" and parts[i].isdigit():
            return os.sep.join(parts[:i + 1]), "/".join(parts[i + 1:])
    return None


def packed_bytes(path: str) -> bytes | None:
    """The content of *path* from its job's ``meta.zip``, or None (no pack, or not in it)."""
    where = job_dir_of(path)
    if where is None or not where[1]:
        return None
    try:
        with zipfile.ZipFile(os.path.join(where[0], PACK)) as z:
            return z.read(where[1])
    except (OSError, KeyError, zipfile.BadZipFile):
        return None


def is_packed(job_dir: str) -> bool:
    return os.path.exists(os.path.join(job_dir, PACK))


def log_path(path: str) -> str:
    """The file to read for log or report *path*: itself, else its packed ``.gz``, else itself."""
    if not os.path.exists(path) and os.path.exists(path + GZ):
        return path + GZ
    return path


def open_log(path: str):
    """Open a log in binary mode, a ``.gz`` one through gzip."""
    return gzip.open(path, "rb") if path.endswith(GZ) else open(path, "rb")


def tail_bytes(path: str, limit: int) -> tuple[int, bytes]:
    """(total size, the last *limit* bytes) of a log, packed or not, reading it once."""
    if not path.endswith(GZ):
        size = os.path.getsize(path)
        with open(path, "rb") as f:
            f.seek(max(0, size - limit))
            return size, f.read()
    keep, total = b"", 0
    with gzip.open(path, "rb") as f:
        while chunk := f.read(1 << 20):
            total += len(chunk)
            keep = (keep + chunk)[-limit:]
    return total, keep


# --------------------------------------------------------------------------- packing


def _sha(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while chunk := f.read(1 << 20):
            h.update(chunk)
    return h.hexdigest()


def _gz_sha(path: str) -> str:
    h = hashlib.sha256()
    with gzip.open(path, "rb") as f:
        while chunk := f.read(1 << 20):
            h.update(chunk)
    return h.hexdigest()


def _fsync(path: str) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _files(job_dir: str) -> list[str]:
    """Plain files of a job directory (relative, '/'-separated), leftovers and kept ones aside."""
    out = []
    for root, _, names in os.walk(job_dir):
        for n in names:
            rel = os.path.relpath(os.path.join(root, n), job_dir).replace(os.sep, "/")
            if rel in KEEP or rel == PACK or ".tmp" in n or n.endswith(GZ):
                continue
            out.append(rel)
    return sorted(out)


def _zipped(rel: str) -> bool:
    """Records go in the zip; logs and reports (anything not JSON) are gzipped beside it."""
    return rel.endswith(".json") or rel == "events.jsonl"


def pack(job_dir: str, frozen: dict | None = None) -> dict:
    """Pack one job directory. Safe to interrupt and to run again. Returns {"files", "before",
    "after"} (counts and bytes on disk, by 4 KiB blocks)."""
    unpack(job_dir)  # a pack left by an interrupted run: start from plain files again
    rels = _files(job_dir)
    before = _usage(job_dir)
    zrel = [r for r in rels if _zipped(r)]
    grel = [r for r in rels if not _zipped(r)]
    ztmp = os.path.join(job_dir, PACK + ".tmp")
    with zipfile.ZipFile(ztmp, "w", zipfile.ZIP_DEFLATED) as z:
        for r in zrel:
            z.write(os.path.join(job_dir, r), r)
    _fsync(ztmp)
    for r in grel:
        src = os.path.join(job_dir, r)
        tmp = src + GZ + ".tmp"
        with open(src, "rb") as fi, gzip.open(tmp, "wb", compresslevel=6) as fo:
            shutil.copyfileobj(fi, fo, 1 << 20)
        _fsync(tmp)
    # verify everything against the originals before anything is removed
    with zipfile.ZipFile(ztmp) as z:
        for r in zrel:
            if hashlib.sha256(z.read(r)).hexdigest() != _sha(os.path.join(job_dir, r)):
                raise OSError(f"pack of {job_dir} does not match {r}")
    for r in grel:
        src = os.path.join(job_dir, r)
        if _gz_sha(src + GZ + ".tmp") != _sha(src):
            raise OSError(f"pack of {job_dir} does not match {r}")
    for r in grel:
        os.replace(os.path.join(job_dir, r) + GZ + ".tmp", os.path.join(job_dir, r) + GZ)
    os.replace(ztmp, os.path.join(job_dir, PACK))
    if frozen is not None:
        _set_frozen(job_dir, frozen)
    for d in {os.path.dirname(os.path.join(job_dir, r)) for r in rels} | {job_dir}:
        _fsync(d)
    for r in rels:  # the pack is complete and checked: the plain files go
        os.unlink(os.path.join(job_dir, r))
    _fsync(job_dir)
    return {"files": (before[0], _usage(job_dir)[0]), "bytes": (before[1], _usage(job_dir)[1])}


def unpack(job_dir: str) -> bool:
    """Restore a packed job's plain files (byte for byte). Safe to interrupt and to run again.
    Returns whether there was anything to unpack."""
    zpath = os.path.join(job_dir, PACK)
    gzs = []
    for root, _, names in os.walk(job_dir):
        gzs += [os.path.join(root, n) for n in names if n.endswith(GZ)]
    if not os.path.exists(zpath) and not gzs:
        _clean(job_dir)
        return False
    written = []
    if os.path.exists(zpath):
        with zipfile.ZipFile(zpath) as z:
            for r in z.namelist():
                dst = os.path.join(job_dir, *r.split("/"))
                if os.path.exists(dst):  # a plain file wins (an interrupted pack or unpack)
                    continue
                os.makedirs(os.path.dirname(dst), mode=0o700, exist_ok=True)
                with open(dst + ".tmp", "wb") as f:
                    f.write(z.read(r))
                    f.flush()
                    os.fsync(f.fileno())
                os.replace(dst + ".tmp", dst)
                written.append(dst)
    for g in gzs:
        dst = g[:-len(GZ)]
        if os.path.exists(dst):
            continue
        with gzip.open(g, "rb") as fi, open(dst + ".tmp", "wb") as fo:
            shutil.copyfileobj(fi, fo, 1 << 20)
            fo.flush()
            os.fsync(fo.fileno())
        os.replace(dst + ".tmp", dst)
        written.append(dst)
    for d in {os.path.dirname(p) for p in written} | {job_dir}:
        _fsync(d)
    for g in gzs:
        os.unlink(g)
    if os.path.exists(zpath):
        os.unlink(zpath)
    _set_frozen(job_dir, None)
    _clean(job_dir)
    return True


def _clean(job_dir: str) -> None:
    """Remove what an interrupted pack or unpack left: files ending in ``.tmp`` (nodus's own
    atomic writes end in ``.tmp.<pid>``, and a packed job is not running)."""
    for root, _, names in os.walk(job_dir):
        for n in names:
            if n.endswith(".tmp"):
                try:
                    os.unlink(os.path.join(root, n))
                except OSError:
                    pass


def _set_frozen(job_dir: str, frozen: dict | None) -> None:
    """Keep (or drop) the blinded view's numbers in public.json, so that view never opens a pack."""
    from ._shim import write_json_atomic

    path = os.path.join(job_dir, "public.json")
    try:
        with open(path) as f:
            pub = json.load(f)
    except (OSError, ValueError):
        return
    if frozen is None and "frozen" not in pub:
        return
    pub = {k: v for k, v in pub.items() if k != "frozen"}
    if frozen is not None:
        pub["frozen"] = frozen
    write_json_atomic(path, pub)


def _usage(job_dir: str) -> tuple[int, int]:
    """(files, bytes on disk counted in 4 KiB blocks) of a job directory."""
    n = size = 0
    for root, _, names in os.walk(job_dir):
        for name in names:
            try:
                s = os.stat(os.path.join(root, name)).st_size
            except OSError:
                continue
            n += 1
            size += -(-s // 4096) * 4096
    return n, size


def read_text(path: str) -> str:
    """A whole log, packed or not (for ``Job.logs()``)."""
    with open_log(log_path(path)) as f:
        return io.TextIOWrapper(f, errors="replace").read()
