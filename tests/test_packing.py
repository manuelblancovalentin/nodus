"""Packing archived jobs (jobfiles.py): fewer, smaller files, read exactly as before."""

import hashlib
import json
import os
import subprocess
import sys

import pytest

import nodus
from nodus import api
from nodus import archiving as AR
from nodus import jobfiles
from nodus import milestones as MS
from nodus.store import Store
from nodus.util import read_json

from .conftest import TIERS, nodus as cli, wait_for

SRC = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src")

WORK = ("import nodus, sys\n"
        "nodus.steps('load', 'fit')\n"
        "for i in range(2000):\n    print(f'line {i} value={i * 7 % 13}')\n"
        "nodus.progress(1, 1, step='load')\nnodus.progress(3, 4, step='fit')\n"
        "nodus.metric('loss', 0.25)\nsys.exit(int(sys.argv[1]))\n")


def tree(d: str) -> dict:
    """{relative path: sha256} of every file under *d*."""
    out = {}
    for root, _, names in os.walk(d):
        for n in names:
            p = os.path.join(root, n)
            out[os.path.relpath(p, d)] = hashlib.sha256(open(p, "rb").read()).hexdigest()
    return out


def views(home: str, jid: int) -> dict:
    show = json.loads(cli("show", str(jid), "--json", home=home, check=True).stdout)
    show.pop("attempts", None)  # attempt directories and paths: compared apart
    return {"show": show, "log": cli("logs", str(jid), home=home, check=True).stdout,
            "tail": cli("logs", str(jid), "-n", "3", home=home, check=True).stdout,
            "ls": json.loads(cli("ls", "--archived", "--json", home=home, check=True).stdout),
            "text": cli("show", str(jid), home=home, check=True).stdout.replace(".gz", "")}


def finished(home, tier, code=0, name="work"):
    with nodus.JobManager(home, project="pack", tier=tier):
        j = nodus.submit([sys.executable, "-c", WORK, str(code)], name=name)
        api.wait([j], Store(home), timeout=60)
    return int(j)


@pytest.mark.parametrize("tier", TIERS)
def test_packed_jobs_read_exactly_as_before(home, tier):
    ok, bad = finished(home, tier), finished(home, tier, code=3, name="bad")
    st = Store(home)
    api.archive([ok, bad], st)
    before = {j: views(home, j) for j in (ok, bad)}
    files = {j: tree(st.job_dir(j)) for j in (ok, bad)}
    r = json.loads(cli("archive", "--pack", "--json", home=home, check=True).stdout)
    assert [o["result"] for o in r["jobs"]] == ["packed", "packed"] and r["files"][1] < r["files"][0] / 2
    for j in (ok, bad):
        d = st.job_dir(j)
        assert sorted(tree(d)) == ["attempts/1/output.log.gz", "attempts/1/progress.jsonl.gz",
                                   "attempts/1/progress.times.gz", "meta.zip", "public.json"]
        assert views(home, j) == before[j]
    assert (read_json(os.path.join(home, "store.json")) or {}).get("packed") is True
    # the index is rebuilt from packed files as from plain ones
    cli("reindex", home=home, check=True)
    assert views(home, ok) == before[ok]
    # the Python API and the progress reader
    assert "line 1999" in nodus.Job(ok, st).logs()
    raw = MS.for_job(st, ok)
    assert MS.overall(raw) == pytest.approx(0.875) and MS.summary(st, ok)["metrics"]["loss"]["last"] == 0.25
    # unpacking gives back the very same files
    cli("archive", "--unpack", str(ok), home=home, check=True)
    after = tree(st.job_dir(ok))
    assert {k: v for k, v in after.items() if k != "public.json"} == \
        {k: v for k, v in files[ok].items() if k != "public.json"}
    assert "frozen" not in read_json(os.path.join(st.job_dir(ok), "public.json"))


def test_a_write_to_a_packed_job_unpacks_it_first(home):
    j = finished(home, "detached")
    st = Store(home)
    api.archive([j], st)
    AR.pack_one(st, j)
    assert AR.is_packed(st, j)
    api.archive([j], st, undo=True)  # an event: the events in the pack must not be hidden
    assert not AR.is_packed(st, j) and os.path.exists(os.path.join(st.job_dir(j), "spec.json"))
    kinds = [e["type"] for e in st.events(j)]
    assert kinds[-2:] == ["archived", "unarchived"]
    assert not any(n.endswith(".gz") for n in tree(st.job_dir(j)))


def test_only_archived_settled_jobs_are_packed(home):
    st = Store(home)
    with nodus.JobManager(home, project="pack", tier="detached"):
        long = nodus.submit(["sleep", "30"], name="long")
        done = nodus.submit(["true"], name="done")
        api.wait([done], st, timeout=30)
        later = nodus.submit(["true"], name="later", when=f"ok({int(done)}) && started({int(long)})")
    with pytest.raises(ValueError, match="not archived"):
        AR.pack_one(st, int(done))
    api.archive([int(done)], st)
    st.refresh(int(later))
    with pytest.raises(ValueError, match="depend on it"):
        AR.pack_one(st, int(done))
    api.cancel([int(long), int(later)], st)
    assert wait_for(lambda: st.refresh(int(later))["state"] in ("cancelled", "skipped", "dependency_failed"), 30)
    AR.pack_one(st, int(done))
    assert AR.is_packed(st, int(done))


@pytest.mark.parametrize("stop_after", [0, 1, 3, 6])
def test_an_interrupted_pack_or_unpack_loses_nothing(home, monkeypatch, stop_after):
    j = finished(home, "detached")
    st = Store(home)
    api.archive([j], st)
    d = st.job_dir(j)
    want = views(home, j)
    original = tree(d)
    real_unlink = os.unlink
    calls = []

    def dying_unlink(p, *a, **k):
        calls.append(p)
        if len(calls) > stop_after:
            raise OSError("killed")
        return real_unlink(p, *a, **k)

    monkeypatch.setattr(os, "unlink", dying_unlink)
    with pytest.raises(OSError):
        jobfiles.pack(d)
    monkeypatch.setattr(os, "unlink", real_unlink)
    assert views(home, j) == want  # half packed: still reads the same
    jobfiles.pack(d)  # and running it again completes it
    assert AR.is_packed(st, j) and views(home, j) == want
    calls.clear()
    stop_after = min(stop_after, 2)  # unpacking removes three files: two logs and the zip
    monkeypatch.setattr(os, "unlink", dying_unlink)
    with pytest.raises(OSError):
        jobfiles.unpack(d)
    monkeypatch.setattr(os, "unlink", real_unlink)
    assert views(home, j) == want
    jobfiles.unpack(d)
    assert {k: v for k, v in tree(d).items() if k != "public.json"} == \
        {k: v for k, v in original.items() if k != "public.json"}


def test_the_blinded_view_opens_no_pack(home, tmp_path):
    j = finished(home, "detached")
    st = Store(home)
    api.archive([j], st)

    def blinded():
        audit = tmp_path / "opened.txt"
        code = ("import sys, json\nopened = []\n"
                "sys.addaudithook(lambda ev, a: opened.append(str(a[0])) if ev == 'open' else None)\n"
                "import nodus\nprint(json.dumps(nodus.blinded_view('pack')))\n"
                f"open({str(audit)!r}, 'w').write('\\n'.join(opened))\n")
        r = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True,
                           env=dict(os.environ, NODUS_HOME=home, PYTHONPATH=SRC))
        assert r.returncode == 0, r.stderr
        return json.loads(r.stdout.strip().splitlines()[-1]), audit.read_text().splitlines()

    rows, _ = blinded()
    AR.pack_one(st, j)
    packed, opened = blinded()
    assert packed == rows and rows[0]["done"] == 3 and rows[0]["cpu_s"] is not None
    jobs = [p for p in opened if f"{os.sep}jobs{os.sep}" in p]
    assert jobs and all(p.endswith("public.json") or p.endswith(f"jobs{os.sep}{j}") for p in jobs), jobs


def test_the_policy_packs_in_the_background(home):
    st = Store(home)
    j = finished(home, "detached")
    api.archive([j], st)
    assert AR.due(st) == []  # off by default
    r = cli("archive", "--pack-after", "0s", home=home, check=True)
    assert "0s after archiving" in r.stdout
    assert AR.due(st) == [j]
    assert "packing archived jobs: 0s after archiving" in cli("archive", "--auto", home=home, check=True).stdout
    assert AR.start_packing(st)
    assert wait_for(lambda: AR.is_packed(st, j), 30)
    assert AR.due(st) == []
    cli("archive", "--pack-after", "off", home=home, check=True)
    assert AR.pack_after(st) is None and AR.policy(st) is not None  # the archiving policy is kept


def test_a_packed_log_tail_reads_once(tmp_path):
    """The panel and `logs -n` read a packed log's end without a seek (gzip has none)."""
    import gzip

    p = tmp_path / "output.log.gz"
    with gzip.open(p, "wb") as f:
        f.write(b"".join(f"line {i}\n".encode() for i in range(100000)))
    total, tail = jobfiles.tail_bytes(str(p), 64)
    assert total == sum(len(f"line {i}\n") for i in range(100000)) and tail.endswith(b"line 99999\n")
    assert len(tail) == 64
    assert jobfiles.log_path(str(tmp_path / "output.log")) == str(p)
