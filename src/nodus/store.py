"""The nodus store: durable files (the truth) plus a rebuildable SQLite index.

Layout::

    $NODUS_HOME/                     default: $XDG_STATE_HOME/nodus (~/.local/state/nodus)
      store.json                     store id + schema version
      next_id                        job id counter (ids are also claimed with mkdir)
      jobs/<id>/spec.json            immutable job specification (+ provenance)
      jobs/<id>/env.json             0600, only while the job waits to be launched
      jobs/<id>/events.jsonl         append-only: cancel, dependency_failed, resolve, ...
      jobs/<id>/attempts/<n>/        intent.json launch.json launcher.json shim.json
                                     exit.json output.log
    $NODUS_INDEX_DIR/                local disk; default $NODUS_HOME, or
                                     /var/tmp/nodus-<uid>/<store_id> if $NODUS_HOME is on NFS etc.
      index.sqlite                   WAL; `nodus reindex` rebuilds it from the files
      lock                           flock for id allocation and admission ticks
"""

from __future__ import annotations

import contextlib
import fcntl
import json
import os
import secrets
import sqlite3
import stat
import time

from . import reconcile
from . import states as S
from .util import append_jsonl, is_network_fs, read_json, read_jsonl, write_json_atomic

SCHEMA = 1
# Job formats: what a job's spec needs from the admission pass that starts it. A job records the
# lowest format that describes it, so older versions keep running everything they can:
#   1  everything up to 0.2.0a4
#   2  "limits" (0.2.0a5): an older version would start the job without them, so it holds it instead
#   3  delay(), check(), exists() or cancelled() in the condition (0.3.0): older versions cannot parse them
#   4  state(), stalled(), plateau() or metric() in the condition (0.4.0)
JOB_SCHEMA = 4


def job_schema(spec: dict) -> int:
    """The lowest job format that describes this spec."""
    import re

    when = spec.get("when") or ""
    if re.search(r"(?<![\w.\-])(state|stalled|plateau|metric)\(", when):
        return 4
    if any(f"{t}(" in when for t in ("delay", "check", "exists", "cancelled")):
        return 3
    return 2 if spec.get("limits") else SCHEMA


class ObservedDependencyError(ValueError):
    """An observed job was named as a dependency."""


class StoreVersionError(RuntimeError):
    """The store was written by a newer, incompatible nodus."""

_INDEX_SQL = """
CREATE TABLE IF NOT EXISTS jobs (
  id INTEGER PRIMARY KEY,
  kind TEXT NOT NULL,            -- 'task' | 'flow'
  parent INTEGER,               -- flow id for tasks of a flow
  key TEXT,                     -- task key within its flow
  project TEXT NOT NULL,
  scope TEXT NOT NULL DEFAULT '',  -- nested namespace inside the project: 'sweep' or 'sweep/lr'
  name TEXT,
  tags TEXT NOT NULL DEFAULT '[]',
  cmd TEXT,
  state TEXT NOT NULL,
  resolved INTEGER NOT NULL DEFAULT 0,
  archived INTEGER NOT NULL DEFAULT 0,  -- hidden from ls/watch (nodus archive); files are kept
  priority INTEGER NOT NULL DEFAULT 0,  -- admission order (higher first); spec + 'priority' events
  slots INTEGER NOT NULL DEFAULT 1,     -- units taken from each slot pool while running
  queue TEXT,                           -- why a ready job is still waiting (set by the tick)
  needs TEXT,                           -- {"gpu": 2}: named resources (JSON, from the spec)
  alloc TEXT,                           -- what the latest attempt was given (JSON, from intent.json)
  attempts INTEGER NOT NULL DEFAULT 0,
  created REAL NOT NULL,
  started REAL,
  ended REAL,
  exit_code INTEGER,
  signal TEXT,
  termination TEXT,
  cpu_s REAL,
  wall_s REAL,
  maxrss_kb INTEGER,
  evidence TEXT
);
CREATE INDEX IF NOT EXISTS jobs_state ON jobs(state);
CREATE INDEX IF NOT EXISTS jobs_project ON jobs(project);
CREATE INDEX IF NOT EXISTS jobs_parent ON jobs(parent);
CREATE TABLE IF NOT EXISTS deps (
  job INTEGER NOT NULL,
  dep INTEGER NOT NULL,
  type TEXT NOT NULL,
  PRIMARY KEY (job, dep)
);
CREATE INDEX IF NOT EXISTS deps_dep ON deps(dep);
CREATE TABLE IF NOT EXISTS meta (k TEXT PRIMARY KEY, v TEXT);
CREATE TABLE IF NOT EXISTS attempts (  -- one row per attempt: cumulative accounting
  job INTEGER NOT NULL,
  n INTEGER NOT NULL,
  started REAL,
  ended REAL,                 -- NULL while it runs (or if it never recorded an end)
  cpu_s REAL,
  wall_s REAL,
  final INTEGER NOT NULL DEFAULT 0,  -- 1 once exit.json exists: the row never changes again
  PRIMARY KEY (job, n)
);
"""


def attempt_usage(adir: str) -> dict:
    """started/ended/cpu_s/wall_s of one attempt, from its own records."""
    ex = read_json(os.path.join(adir, "exit.json"))
    if ex is None:
        sh = read_json(os.path.join(adir, "shim.json")) or {}
        return {"started": sh.get("started_at"), "ended": None, "cpu_s": None, "wall_s": None, "final": 0}
    cg, ru = ex.get("cgroup") or {}, ex.get("rusage") or {}
    if cg.get("job_cpu_s") is not None:
        cpu = cg["job_cpu_s"]
    elif ru:
        cpu = ru.get("user_s", 0) + ru.get("sys_s", 0)
    else:
        cpu = (ex.get("observed_usage") or {}).get("cpu_s")
    wall = ex.get("wall_s")
    if wall is None and ex.get("started_at") and ex.get("ended_at"):
        wall = ex["ended_at"] - ex["started_at"]
    return {"started": ex.get("started_at"), "ended": ex.get("ended_at"), "cpu_s": cpu, "wall_s": wall, "final": 1}


def default_home() -> str:
    if os.environ.get("NODUS_HOME"):
        return os.path.abspath(os.path.expanduser(os.environ["NODUS_HOME"]))
    base = os.environ.get("XDG_STATE_HOME") or os.path.expanduser("~/.local/state")
    return os.path.join(base, "nodus")


class StoreError(Exception):
    pass


class UnsafeDirectoryError(RuntimeError):
    """A directory nodus would keep its index in is not safely ours (shared machines)."""


INDEX_BASE = "/var/tmp"  # where the index goes when the store is on a network filesystem


def private_dir(path: str) -> None:
    """Create PATH (mode 0700) if missing, then insist that it is a real directory, owned by us, that
    nobody else can write. In a shared directory such as /var/tmp another user could otherwise create
    it first and then swap our lock file or index for symlinks of their choosing."""
    try:
        os.mkdir(path, 0o700)
    except FileExistsError:
        pass
    st = os.lstat(path)
    if not stat.S_ISDIR(st.st_mode) or st.st_uid != os.getuid() or st.st_mode & 0o022:
        what = "a symlink" if stat.S_ISLNK(st.st_mode) else (
            "not a directory" if not stat.S_ISDIR(st.st_mode) else
            f"owned by uid {st.st_uid}" if st.st_uid != os.getuid() else
            f"writable by others (mode {oct(st.st_mode & 0o777)})")
        raise UnsafeDirectoryError(
            f"refusing to keep the nodus index in {path}: it is {what}, so another user could control it. "
            "If it is yours, fix or remove it; or set NODUS_INDEX_DIR to a private directory on a local disk")


class Store:
    def __init__(self, home: str | None = None):
        from . import _platform

        _platform.require()  # before anything is created
        self.home = os.path.abspath(home or default_home())
        if not os.path.isdir(self.home):  # a new store is private; an existing one keeps its permissions
            os.makedirs(self.home, mode=0o700, exist_ok=True)
        os.makedirs(os.path.join(self.home, "jobs"), mode=0o700, exist_ok=True)
        meta_path = os.path.join(self.home, "store.json")
        meta = read_json(meta_path)
        if meta is None:
            from . import __version__

            meta = {"schema": SCHEMA, "store_id": secrets.token_hex(4), "created": time.time(),
                    "created_by": f"nodus {__version__}"}
            try:  # first writer wins
                fd = os.open(meta_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
                os.write(fd, (json.dumps(meta, indent=1) + "\n").encode())
                os.close(fd)
            except FileExistsError:
                time.sleep(0.05)
                meta = read_json(meta_path) or meta
        if int(meta.get("schema") or 0) > SCHEMA:  # written by a newer nodus: don't touch it
            from . import __version__

            raise StoreVersionError(
                f"the store {self.home} has schema {meta['schema']} ({meta.get('created_by') or 'a newer nodus'}); "
                f"nodus {__version__} understands schema {SCHEMA}. Use the nodus version that wrote it, "
                f"or restore a backup made for this version (docs/install.md, 'Rolling back')")
        self.schema = int(meta.get("schema") or SCHEMA)
        self.created_by = meta.get("created_by")
        self.store_id: str = meta["store_id"]
        self.index_dir = self._index_dir()
        if os.path.dirname(os.path.dirname(self.index_dir)) == INDEX_BASE:  # shared with every user
            private_dir(os.path.dirname(self.index_dir))
            private_dir(self.index_dir)
        else:
            os.makedirs(self.index_dir, mode=0o700, exist_ok=True)
        self._db: sqlite3.Connection | None = None
        self._lock_depth = 0
        self._lock_fd: int | None = None

    # ------------------------------------------------------------------ paths
    def _index_dir(self) -> str:
        if os.environ.get("NODUS_INDEX_DIR"):
            return os.path.abspath(os.path.expanduser(os.environ["NODUS_INDEX_DIR"]))
        if is_network_fs(self.home):
            return os.path.join(INDEX_BASE, f"nodus-{os.getuid()}", self.store_id)
        return self.home

    def job_dir(self, job_id: int) -> str:
        return os.path.join(self.home, "jobs", str(job_id))

    def attempt_dir(self, job_id: int, n: int) -> str:
        return os.path.join(self.job_dir(job_id), "attempts", str(n))

    def unit_name(self, job_id: int, n: int) -> str:
        return f"nodus-{self.store_id}-{job_id}-{n}.service"

    # ------------------------------------------------------------------ locking
    @contextlib.contextmanager
    def lock(self):
        """Re-entrant exclusive store lock (flock on local disk; released if we die)."""
        if self._lock_depth == 0:
            fd = os.open(os.path.join(self.index_dir, "lock"), os.O_RDWR | os.O_CREAT, 0o600)
            fcntl.flock(fd, fcntl.LOCK_EX)
            self._lock_fd = fd
        self._lock_depth += 1
        try:
            yield
        finally:
            self._lock_depth -= 1
            if self._lock_depth == 0 and self._lock_fd is not None:
                os.close(self._lock_fd)  # closing releases the flock
                self._lock_fd = None

    # ------------------------------------------------------------------ index
    @property
    def db(self) -> sqlite3.Connection:
        if self._db is None:
            path = os.path.join(self.index_dir, "index.sqlite")
            db = sqlite3.connect(path, timeout=30, isolation_level=None)
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA busy_timeout=30000")
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("PRAGMA synchronous=NORMAL")
            db.executescript(_INDEX_SQL)
            cols = {r[1] for r in db.execute("PRAGMA table_info(jobs)")}
            for col, decl in (("scope", "TEXT NOT NULL DEFAULT ''"), ("archived", "INTEGER NOT NULL DEFAULT 0"),
                              ("priority", "INTEGER NOT NULL DEFAULT 0"), ("slots", "INTEGER NOT NULL DEFAULT 1"),
                              ("queue", "TEXT"), ("needs", "TEXT"), ("alloc", "TEXT")):
                if col not in cols:  # index created by an older version
                    db.execute(f"ALTER TABLE jobs ADD COLUMN {col} {decl}")
            db.execute("CREATE INDEX IF NOT EXISTS jobs_name ON jobs(project, scope, name)")
            db.execute("UPDATE jobs SET scope=replace(scope, '::', '/') WHERE scope LIKE '%::%'")  # 0.2.0a0
            self._db = db
            if (db.execute("SELECT COUNT(*) FROM attempts").fetchone()[0] == 0 and
                    db.execute("SELECT COUNT(*) FROM jobs WHERE attempts > 0").fetchone()[0]):
                for (jid,) in db.execute("SELECT id FROM jobs WHERE kind='task' AND attempts > 0").fetchall():
                    self._index_attempts(jid)  # index made before per-attempt accounting existed
        return self._db

    def close(self) -> None:
        if self._db is not None:
            self._db.close()
            self._db = None

    # ------------------------------------------------------------------ jobs
    def _alloc_id(self) -> int:
        path = os.path.join(self.home, "next_id")
        try:
            with open(path) as f:
                nid = int(f.read().strip() or 1)
        except (FileNotFoundError, ValueError):
            nid = 1
        while True:
            try:
                os.mkdir(self.job_dir(nid), 0o700)
                break
            except FileExistsError:
                nid += 1
        write_json_atomic(path, nid + 1)  # a bare JSON integer
        return nid

    def create_job(self, spec: dict, env: dict | None = None) -> int:
        """Persist a job spec and index it. Caller must hold the lock."""
        for d in spec.get("deps") or []:  # every path that creates jobs ends here
            dep = read_json(os.path.join(self.job_dir(d["job"]), "spec.json")) or {}
            if dep.get("observed"):
                raise ObservedDependencyError(
                    f"job {d['job']} observes a process nodus did not start: it cannot be a dependency "
                    "(observation is kept apart from execution)")
        with self.lock():
            jid = self._alloc_id()
            spec = dict(spec, id=jid, created=spec.get("created") or time.time(),
                        schema=job_schema(spec))
            d = self.job_dir(jid)
            write_json_atomic(os.path.join(d, "public.json"), {  # what the blinded view may read
                "opaque": "o-" + secrets.token_hex(5), "project": spec.get("project"),
                "kind": spec.get("kind", "task"), "observed": bool(spec.get("observed")),
                "created": round(spec["created"], 3)})
            if env is not None:
                write_json_atomic(os.path.join(d, "env.json"), env, mode=0o600)
            write_json_atomic(os.path.join(d, "spec.json"), spec)
            self._index_spec(spec)
            return jid

    def _index_spec(self, spec: dict) -> None:
        db = self.db
        db.execute(
            "INSERT OR REPLACE INTO jobs(id, kind, parent, key, project, scope, name, tags, cmd, state, created,"
            " priority, slots, needs) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (spec["id"], spec.get("kind", "task"), spec.get("parent"), spec.get("key"), spec["project"],
             (spec.get("scope") or "").replace("::", "/"),  # 0.2.0a0 stored 'a::b'
             spec.get("name"), json.dumps(spec.get("tags", [])), spec.get("display"),
             S.WAITING, spec["created"], int(spec.get("priority") or 0),
             int(spec["slots"]) if spec.get("slots") is not None else 1,
             json.dumps(spec["needs"]) if spec.get("needs") else None),
        )
        db.execute("DELETE FROM deps WHERE job=?", (spec["id"],))
        for d in spec.get("deps", []):
            db.execute("INSERT OR REPLACE INTO deps(job, dep, type) VALUES (?,?,?)", (spec["id"], d["job"], d["type"]))

    def opaque(self, job_id: int) -> str | None:
        """The job's opaque public id (blinded views and notifications use it instead of names)."""
        pub = read_json(os.path.join(self.job_dir(job_id), "public.json"))
        if pub is None:  # a job from an older store: give it one now
            sp = self.spec(job_id)
            pub = {"opaque": "o-" + secrets.token_hex(5), "project": sp.get("project"),
                   "kind": sp.get("kind", "task"), "observed": bool(sp.get("observed")),
                   "created": round(sp.get("created") or time.time(), 3)}
            try:
                fd = os.open(os.path.join(self.job_dir(job_id), "public.json"), os.O_WRONLY | os.O_CREAT | os.O_EXCL,
                             0o644)
                os.write(fd, (json.dumps(pub) + "\n").encode())
                os.close(fd)
            except FileExistsError:
                pub = read_json(os.path.join(self.job_dir(job_id), "public.json")) or pub
        return pub.get("opaque")

    def spec(self, job_id: int) -> dict:
        sp = read_json(os.path.join(self.job_dir(job_id), "spec.json"))
        if sp is None:
            raise StoreError(f"no such job: {job_id}")
        return sp

    def exists(self, job_id: int) -> bool:
        d = self.job_dir(job_id)
        return os.path.exists(os.path.join(d, "spec.json")) or os.path.exists(os.path.join(d, "meta.zip"))

    def unpack(self, job_id: int) -> bool:
        """Make a packed job's files plain again (before anything writes to it)."""
        from . import jobfiles

        d = self.job_dir(job_id)
        if not jobfiles.is_packed(d) and not self._has_gz(d):
            return False
        with self.lock():
            return jobfiles.unpack(d) if jobfiles.is_packed(d) or self._has_gz(d) else False

    def _has_gz(self, d: str) -> bool:
        try:
            return any(n.endswith(".gz") for a in os.listdir(os.path.join(d, "attempts"))
                       for n in os.listdir(os.path.join(d, "attempts", a)))
        except OSError:
            return False

    def attempts(self, job_id: int) -> list[int]:
        try:
            names = os.listdir(os.path.join(self.job_dir(job_id), "attempts"))
        except FileNotFoundError:
            return []
        return sorted(int(n) for n in names if n.isdigit())

    def new_attempt(self, job_id: int) -> tuple[int, str]:
        if os.path.exists(os.path.join(self.job_dir(job_id), "meta.zip")):
            self.unpack(job_id)
        base = os.path.join(self.job_dir(job_id), "attempts")
        os.makedirs(base, mode=0o700, exist_ok=True)
        n = (self.attempts(job_id) or [0])[-1] + 1
        while True:  # mkdir is the atomic claim: attempt numbers are never reused
            try:
                os.mkdir(os.path.join(base, str(n)), 0o700)
                return n, os.path.join(base, str(n))
            except FileExistsError:
                n += 1

    def events(self, job_id: int) -> list[dict]:
        return read_jsonl(os.path.join(self.job_dir(job_id), "events.jsonl"))

    def add_event(self, job_id: int, type_: str, **data) -> None:
        if os.path.exists(os.path.join(self.job_dir(job_id), "meta.zip")):
            self.unpack(job_id)  # the events are in the pack: appending beside it would hide them
        append_jsonl(os.path.join(self.job_dir(job_id), "events.jsonl"), {"t": time.time(), "type": type_, **data})

    def add_store_event(self, type_: str, **data) -> None:
        """Store-wide changes (slot limits, ...): <home>/events.jsonl."""
        append_jsonl(os.path.join(self.home, "events.jsonl"), {"t": time.time(), "type": type_, **data})

    def priority(self, job_id: int, spec: dict | None = None, events: list | None = None) -> int:
        """Effective priority: the latest 'priority' event, else the spec's."""
        events = self.events(job_id) if events is None else events
        changes = [e["value"] for e in events if e["type"] == "priority"]
        if changes:
            return int(changes[-1])
        return int((spec or self.spec(job_id)).get("priority") or 0)

    def set_queue(self, job_id: int, note: str | None) -> None:
        self.db.execute("UPDATE jobs SET queue=? WHERE id=? AND queue IS NOT ?", (note, job_id, note))

    # ------------------------------------------------------------------ references
    def resolve_ref(self, ref: str, project: str | None, scope: str = "") -> list[int]:
        """Job references are paths, as accepted everywhere a job id is::

            12                    job 12
            prep                  latest top-level job 'prep' in *project*: in *scope* first, then
                                  in each enclosing scope up to the project's root
            sweep/prep            'prep' in scope 'sweep' (relative, like a bare name), or task
                                  'prep' of a flow named 'sweep'; scopes nest: a/b/c/prep
            @vision/prep          absolute: '@' starts at the root of project 'vision'
            @vision/sweep/train   ... and so on down
            sweep/train           a matrix task's name means all of its runs; one run:
            sweep/train:0         by position (from 0), or
            sweep/train:lr=0.1    by its matrix values (any subset, comma-separated)
            12/train              tasks of flow 12

        The old form ``project::scope::name`` is still read, as ``@project/scope/name``.
        Raises StoreError with a helpful message when nothing matches.
        """
        orig = ref = ref.strip()
        if ref.isdigit():
            if not self.exists(int(ref)):
                raise StoreError(f"no such job: {ref}")
            return [int(ref)]
        if "::" in ref:  # 0.2.0a0 syntax
            head, _, rest = ref.partition("::")
            ref = "@" + head + "/" + rest.replace("::", "/")
        absolute = ref.startswith("@")
        segs = ref[1:].split("/") if absolute else ref.split("/")
        member = None
        if ":" in segs[-1] and "[" not in segs[-1]:
            segs[-1], member = segs[-1].split(":", 1)
            if not member:
                raise StoreError(f"malformed reference {orig!r}: nothing after ':'")
        if any(not x for x in segs) or (absolute and len(segs) < 2):
            raise StoreError(f"malformed reference {orig!r}" + (" (an absolute reference is @project/name)"
                                                                if absolute else ""))
        if absolute:
            proj, bases, segs = segs[0], [""], segs[1:]
        else:
            proj, bases, cur = project, [], scope or ""
            while True:  # current scope, then its ancestors
                bases.append(cur)
                if not cur:
                    break
                cur = cur.rpartition("/")[0]

        def top(sc: str, name: str):
            q, args = "SELECT id FROM jobs WHERE parent IS NULL AND name=?", [name]
            if proj:
                q += " AND project=? AND scope=?"
                args += [proj, sc]
            row = self.db.execute(q + " ORDER BY id DESC LIMIT 1", args).fetchone()
            return row["id"] if row else None

        def tasks(fid: int, task: str) -> list[int]:
            rows = self.db.execute("SELECT id, key FROM jobs WHERE parent=? ORDER BY id", (fid,)).fetchall()
            ids = [r["id"] for r in rows if r["key"] == task or (r["key"] or "").split("[", 1)[0] == task]
            if member is None or not ids:
                return ids
            if member.isdigit():
                return ids[int(member):int(member) + 1]
            want = set(member.split(","))
            keys = {r["id"]: r["key"] or "" for r in rows}
            return [i for i in ids if "[" in keys[i]
                    and want <= set(keys[i].split("[", 1)[1].rstrip("]").split(","))]

        if len(segs) == 2 and segs[0].isdigit() and not absolute:  # 12/train
            row = self.db.execute("SELECT id FROM jobs WHERE id=? AND kind='flow'", (int(segs[0]),)).fetchone()
            if row is None:
                raise StoreError(f"no flow with id {segs[0]}")
            ids = tasks(row["id"], segs[1])
            if not ids:
                raise StoreError(f"flow {segs[0]} has no task {segs[1] + (':' + member if member else '')!r}")
            return ids
        join = lambda *xs: "/".join(x for x in xs if x)  # noqa: E731
        flow_seen = None
        for base in bases:
            as_job = None if member else top(join(base, *segs[:-1]), segs[-1])
            as_task: list[int] = []
            if len(segs) >= 2:
                fid = top(join(base, *segs[:-2]), segs[-2])
                if fid is not None and self.db.execute("SELECT kind FROM jobs WHERE id=?", (fid,)).fetchone()[0] == "flow":
                    as_task = tasks(fid, segs[-1])
                    flow_seen = flow_seen or (fid, segs[-2])
            if as_job is not None and as_task:
                raise StoreError(f"{orig!r} is ambiguous: job {as_job} in scope {join(base, *segs[:-1])!r}, or "
                                 f"task(s) {', '.join(map(str, as_task))} of a flow; use the id")
            if as_job is not None:
                return [as_job]
            if as_task:
                return as_task
        where = f" in project {proj!r}" if proj else ""
        if flow_seen and not member:
            raise StoreError(f"flow {flow_seen[1]!r} ({flow_seen[0]}) has no task {segs[-1]!r}")
        if member:
            raise StoreError(f"no run {member!r} of {'/'.join(segs)!r}{where} "
                             "(':' picks one run of a matrix task: flow/task:0 or flow/task:lr=0.1)")
        hint = ""
        other = self.db.execute("SELECT project, scope FROM jobs WHERE parent IS NULL AND name=? ORDER BY id DESC LIMIT 1",
                                (segs[-1],)).fetchone()
        if other and proj:
            hint = f" (there is one at {self.path(other['project'], other['scope'], segs[-1])})"
        raise StoreError(f"no job named {'/'.join(segs)!r}{where}{hint}")

    def ref_of(self, job_id: int) -> str:
        """The absolute reference of a job (@project/scope/name, or .../flow/task), else its id."""
        r = self.db.execute("SELECT project, scope, name, parent, key FROM jobs WHERE id=?", (job_id,)).fetchone()
        if r is None:
            return str(job_id)
        if r["parent"] is not None:
            f = self.db.execute("SELECT project, scope, name FROM jobs WHERE id=?", (r["parent"],)).fetchone()
            if f and f["name"]:
                return self.path(f["project"], f["scope"], f["name"] + "/" + (r["key"] or str(job_id)))
            return f"{r['parent']}/{r['key']}"
        return self.path(r["project"], r["scope"], r["name"]) if r["name"] else str(job_id)

    @staticmethod
    def path(project: str | None, scope: str | None, name: str | None = None) -> str:
        """Absolute reference: @project/scope/name."""
        return "@" + "/".join(x for x in (project, scope, name) if x)

    def label(self, job_id: int) -> str:
        """Short human label for a job: its name (or flow/task key) and id."""
        r = self.db.execute("SELECT name, parent, key FROM jobs WHERE id=?", (job_id,)).fetchone()
        if not r or not (r["name"] or r["key"]):
            return str(job_id)
        return f"{r['name'] or r['key']}#{job_id}"

    def pending_rerun(self, job_id: int, events: list | None = None, atts: list | None = None) -> dict | None:
        """The latest rerun request if no attempt was launched since it was made, else None.
        (Whether it is still waiting, was withdrawn or ruled out is for status() to say.)"""
        events = self.events(job_id) if events is None else events
        req = next((e for e in reversed(events) if e["type"] == "rerun_requested"), None)
        if req is None:
            return None
        atts = self.attempts(job_id) if atts is None else atts
        return req if req.get("after_attempt", 0) == (atts[-1] if atts else 0) else None

    def children(self, flow_id: int) -> list[int]:
        return [r[0] for r in self.db.execute("SELECT id FROM jobs WHERE parent=? ORDER BY id", (flow_id,))]

    # ------------------------------------------------------------------ state
    def status(self, job_id: int, spec: dict | None = None) -> dict:
        """Compute a job's current state from files + OS evidence (no side effects on processes)."""
        spec = spec or self.spec(job_id)
        events = self.events(job_id)
        if spec.get("kind") == "flow":
            return self._flow_status(job_id, spec, events)
        out: dict = {"id": job_id, "kind": "task", "attempt": None, "resolved": False, "evidence": []}
        atts = self.attempts(job_id)
        req = self.pending_rerun(job_id, events, atts)
        if req is not None:
            end = next((e for e in reversed(events) if e["t"] >= req["t"] and e["type"] in
                        ("rerun_withdrawn", "dependency_failed", "skipped")), None)
            if end is None:
                out.update(state=S.WAITING, attempt=atts[-1] if atts else None, rerun=True,
                           evidence=["rerun requested; waiting for admission"
                                     + (" (its condition is ignored)" if req.get("ignore_condition") else "")])
                return out
            if end["type"] != "rerun_withdrawn":  # the condition became false while it waited
                out.update(state=S.SKIPPED if end["type"] == "skipped" else S.DEPENDENCY_FAILED,
                           attempt=atts[-1] if atts else None, evidence=[end.get("reason") or end["type"]],
                           termination=end["type"], ended=end["t"])
                return out
            # withdrawn: the job is what its last attempt (or earlier events) made it
        if not atts:
            ev = [e for e in events if e["type"] in ("cancelled", "dependency_failed", "skipped")]
            if ev:
                e = ev[-1]
                out["state"] = {"cancelled": S.CANCELLED, "skipped": S.SKIPPED}.get(e["type"], S.DEPENDENCY_FAILED)
                out["evidence"] = [e.get("reason") or e["type"]]
                out["termination"] = e["type"]
                out["ended"] = e["t"]
            else:
                out["state"] = S.WAITING
                out["evidence"] = ["not launched yet"]
            return out
        n = atts[-1]
        cancel = any(e["type"] == "cancel_requested" and e.get("attempt") == n for e in events)
        v = reconcile.attempt_state(self.attempt_dir(job_id, n), cancel_requested=cancel)
        if cancel and v.state == S.LOST and v.termination == "supervisor_died":
            v.state, v.termination = S.CANCELLED, "cancelled"
            v.evidence = v.evidence + ["cancelled by user while unsupervised"]
        if spec.get("observed") and v.termination == "observation_ended" and v.exit is not None:
            # the owner's record may land after the process is gone (a child still finishing, the
            # owner's bookkeeping): read it again until it establishes an outcome
            # read it again until it establishes an outcome, for LATE_COMPLETION_S after the end. An
            # outcome found late is pinned (completion.json), so a later run rewriting the same path
            # cannot change it.
            adir = self.attempt_dir(job_id, n)
            pinned = read_json(os.path.join(adir, "completion.json"))
            la = (read_json(os.path.join(adir, "launch.json")) or {}).get("adopt") or {}
            if pinned and pinned.get("outcome"):
                v = reconcile._observed(dict(v.exit, completion=pinned))
            elif la.get("completion"):
                from ._shim import completion_record, write_json_atomic

                comp = completion_record(la["completion"], v.exit.get("started_at") or 0, la.get("external_attempt"),
                                         v.exit.get("ended_at"))
                if comp and comp.get("outcome"):
                    from . import policy

                    if not policy.read_only():
                        try:
                            write_json_atomic(os.path.join(adir, "completion.json"), dict(comp, pinned_at=time.time()))
                        except OSError:
                            pass  # not ours to write (another user's store): still shown, not pinned
                if comp is not None:  # with or without an outcome: what the record says now
                    v = reconcile._observed(dict(v.exit, completion=comp))
        if spec.get("observed") and any(e["type"] == "unobserved" and e.get("attempt") == n for e in events) \
                and v.state in S.LAUNCHED:
            v.state = S.UNKNOWN
            v.evidence = ["observation removed by user; the process was not touched and its outcome is unknown"]
            v.termination = "unobserved"
        out.update(state=v.state, attempt=n, evidence=v.evidence, termination=v.termination)
        for e in events:  # resource windows that closed on this attempt
            if e.get("attempt") != n:
                continue
            if e["type"] == "stopped_by_policy" and v.state in (S.CANCELLED, S.STOPPING):
                out["termination"] = "stopped_by_policy"
                out["evidence"] = [e.get("reason", "stopped by policy")] + [x for x in v.evidence if "cancelled by user" not in x]
            elif e["type"] == "window_closed":
                out["evidence"] = out["evidence"] + [e.get("reason", "ran past a resource window")]
        ex, sh = v.exit or {}, v.shim or read_json(os.path.join(self.attempt_dir(job_id, n), "shim.json")) or {}
        out["started"] = ex.get("started_at") or sh.get("started_at")
        out["ended"] = ex.get("ended_at")
        out["exit_code"] = ex.get("exit_code")
        out["signal"] = ex.get("signal")
        out["wall_s"] = ex.get("wall_s")
        cg = ex.get("cgroup") or {}
        ru = ex.get("rusage") or {}
        if cg.get("job_cpu_s") is not None:
            out["cpu_s"], out["cpu_source"] = cg["job_cpu_s"], "cgroup"
        elif ru:
            out["cpu_s"], out["cpu_source"] = ru.get("user_s", 0) + ru.get("sys_s", 0), "rusage"
        elif spec.get("observed"):  # sampled from /proc while it ran: partial, or unavailable
            us = ex.get("observed_usage") or read_json(os.path.join(self.attempt_dir(job_id, n), "usage.json")) or {}
            out["accounting"] = us.get("accounting") or "unavailable"
            if us.get("samples"):
                out["cpu_s"], out["cpu_source"] = us.get("cpu_s"), "sampled from /proc (partial)"
            else:
                out["cpu_source"] = "unavailable (never sampled)"
            out["maxrss_kb"] = us.get("max_rss_kb")
        if not spec.get("observed"):
            out["maxrss_kb"] = ru.get("maxrss_kb")
        out["memory_peak_bytes"] = cg.get("memory_peak_bytes")
        res = [e for e in events if e["type"] == "resolved" and e.get("attempt") == n]
        if res and v.state in S.RESOLVABLE:
            out["recorded_state"] = v.state
            out["state"] = res[-1]["as"]
            out["resolved"] = True
            out["evidence"] = v.evidence + [f"resolved by user as {res[-1]['as']}: {res[-1].get('note') or ''}".rstrip(": ")]
        return out

    def _flow_status(self, job_id: int, spec: dict, events: list[dict]) -> dict:
        kids = self.children(job_id)
        counts: dict[str, int] = {}
        rows = {r["id"]: r for r in self.db.execute(
            "SELECT id, state, started, ended, cpu_s FROM jobs WHERE parent=?", (job_id,))}
        for k in kids:
            st = rows[k]["state"] if k in rows else S.WAITING
            counts[st] = counts.get(st, 0) + 1
        n = len(kids)
        state = S.flow_state(counts, any(e["type"] == "cancel_requested" for e in events))
        starts = [r["started"] for r in rows.values() if r["started"]]
        ends = [r["ended"] for r in rows.values() if r["ended"]]
        cpu = [r["cpu_s"] for r in rows.values() if r["cpu_s"] is not None]
        tot = self.db.execute("SELECT SUM(a.cpu_s) cpu, SUM(COALESCE(a.wall_s, CASE WHEN a.started IS NOT NULL"
                              " THEN COALESCE(a.ended, ?) - a.started END)) wall, COUNT(*) k FROM attempts a"
                              " JOIN jobs j ON a.job=j.id WHERE j.parent=?", (time.time(), job_id)).fetchone()
        summary = ", ".join(f"{v} {k}" for k, v in sorted(counts.items()))
        return {
            "id": job_id, "kind": "flow", "state": state, "attempt": None, "resolved": False,
            "evidence": [f"{n} tasks: {summary}" if n else "empty flow"],
            "started": min(starts) if starts else None,
            "ended": max(ends) if state in S.TERMINAL and ends else None,
            "cpu_s": sum(cpu) if cpu else None, "cpu_source": "sum of tasks (latest attempts)",
            "cpu_s_total": tot["cpu"], "wall_s_total": tot["wall"], "attempts": tot["k"],
            "counts": counts, "tasks": n,
        }

    def _index_attempts(self, job_id: int) -> tuple[int, float | None, float | None]:
        """Record every attempt's usage (final rows are never re-read). Returns (attempts,
        cumulative cpu_s, cumulative wall_s); wall counts a running attempt up to now."""
        db = self.db
        final = {r[0] for r in db.execute("SELECT n FROM attempts WHERE job=? AND final=1", (job_id,))}
        for n in self.attempts(job_id):
            if n not in final:
                u = attempt_usage(self.attempt_dir(job_id, n))
                db.execute("INSERT OR REPLACE INTO attempts(job, n, started, ended, cpu_s, wall_s, final)"
                           " VALUES (?,?,?,?,?,?,?)", (job_id, n, u["started"], u["ended"], u["cpu_s"],
                                                       u["wall_s"], u["final"]))
        r = db.execute("SELECT COUNT(*) k, SUM(cpu_s) cpu, SUM(COALESCE(wall_s, CASE WHEN started IS NOT NULL"
                       " THEN COALESCE(ended, ?) - started END)) wall FROM attempts WHERE job=?",
                       (time.time(), job_id)).fetchone()
        return r["k"], r["cpu"], r["wall"]

    def _notify_since(self) -> float | None:
        """When local notifications were turned on (None: off). Re-read whenever the file changes."""
        path = os.path.join(self.home, "notify.json")
        try:
            m = os.stat(path).st_mtime_ns
        except FileNotFoundError:
            return None
        if getattr(self, "_notify_m", None) != m:
            cfg = read_json(path) or {}
            self._notify_cfg, self._notify_m = (cfg.get("since") or 0) if cfg.get("enabled") else None, m
        return self._notify_cfg

    def _emit(self, job_id: int, spec: dict, st: dict) -> None:
        """Local notifications for settled facts (idempotent: one event per key, ever)."""
        from ._shim import emit_event

        n, state, term = st.get("attempt"), st["state"], st.get("termination")
        if st.get("kind") != "task" or not n or state in S.ACTIVE:
            return
        base = {"job": job_id, "attempt": n, "project": spec.get("project"), "ref": self.ref_of(job_id),
                "opaque": self.opaque(job_id)}
        if spec.get("observed"):
            emit_event(self.home, f"obs:{job_id}:{n}:ended", dict(base, kind="observation.ended"))
            if term in ("completed", "failed", "checkpoint", "retry"):
                emit_event(self.home, f"job:{job_id}:{n}:{term}", dict(base, kind=f"job.{term}"))
        elif state in S.TERMINAL or state == S.UNKNOWN:
            emit_event(self.home, f"job:{job_id}:{n}:{state}", dict(base, kind=f"job.{state}"))
        if st.get("resolved"):
            emit_event(self.home, f"job:{job_id}:{n}:resolved:{state}", dict(base, kind=f"job.resolved_{state}"))

    def refresh(self, job_id: int, spec: dict | None = None) -> dict:
        spec = spec or self.spec(job_id)
        st = self.status(job_id, spec)
        since = self._notify_since()
        if since is not None and (st.get("ended") or time.time()) >= since:  # only what ends while it is on
            self._emit(job_id, spec, st)
        if st.get("kind") == "task":
            st["attempts"], st["cpu_s_total"], st["wall_s_total"] = self._index_attempts(job_id)
        events = self.events(job_id)
        marks = [e["type"] for e in events if e["type"] in ("archived", "unarchived")]
        st["archived"] = bool(marks) and marks[-1] == "archived"
        st["priority"] = self.priority(job_id, spec, events)
        alloc = None
        if spec.get("needs") and st.get("attempt"):
            alloc = (read_json(os.path.join(self.attempt_dir(job_id, st["attempt"]), "intent.json")) or {}).get("alloc")
        self.db.execute(
            "UPDATE jobs SET state=?, resolved=?, archived=?, priority=?, attempts=?, started=?, ended=?, exit_code=?,"
            " signal=?, termination=?, cpu_s=?, wall_s=?, maxrss_kb=?, evidence=?, alloc=?,"
            " queue=CASE WHEN ?='waiting' THEN queue END WHERE id=?",
            (st["state"], int(st.get("resolved", False)), int(st["archived"]), st["priority"],
             st.get("attempt") or 0, st.get("started"),
             st.get("ended"), st.get("exit_code"), st.get("signal"), st.get("termination"),
             st.get("cpu_s"), st.get("wall_s"), st.get("maxrss_kb"), json.dumps(st.get("evidence", [])),
             json.dumps(alloc) if alloc else None, st["state"], job_id),
        )
        return st

    def refresh_active(self) -> None:
        """Re-evaluate every job whose state can still change (tasks first, then flows)."""
        rows = self.db.execute(
            "SELECT id, kind FROM jobs WHERE state IN (%s) ORDER BY kind DESC, id"
            % ",".join("?" * len(S.NEEDS_RECONCILE)), tuple(S.NEEDS_RECONCILE)).fetchall()
        for r in rows:  # 'task' sorts after 'flow' with DESC -> tasks first
            self.refresh(r["id"])

    def reindex(self) -> int:
        with self.lock():
            self.close()
            for suffix in ("", "-wal", "-shm"):
                with contextlib.suppress(FileNotFoundError):
                    os.unlink(os.path.join(self.index_dir, "index.sqlite" + suffix))
            n = 0
            ids = sorted(int(x) for x in os.listdir(os.path.join(self.home, "jobs")) if x.isdigit())
            specs = []
            for jid in ids:
                sp = read_json(os.path.join(self.job_dir(jid), "spec.json"))
                if sp is None:
                    continue  # an id claimed by a submit that crashed before writing its spec
                self._index_spec(sp)
                specs.append(sp)
                n += 1
            for sp in sorted(specs, key=lambda s: s.get("kind") == "flow"):
                self.refresh(sp["id"], sp)
            return n
