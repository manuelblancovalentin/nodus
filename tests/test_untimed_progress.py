"""Progress lines without a time of their own (``echo 'train 3/10' >> $NODUS_PROGRESS``, the
documented way) still give an ETA: the supervisor notes when they arrive (progress.times), and a
job without such notes falls back to the straight line from its start."""

import gzip
import json
import os
import sys
import time

import pytest

import nodus
from nodus import api
from nodus import forecast
from nodus import milestones as MS
from nodus.store import Store

from .conftest import TIERS, wait_for

T0 = 1.8e9


def fold(tmp_path, lines, notes=None, mtime=None):
    p = tmp_path / "progress.jsonl"
    p.write_text("".join(x + "\n" for x in lines))
    if notes is not None:
        (tmp_path / MS.TIMES).write_text("".join(f"{s} {t}\n" for s, t in notes))
    if mtime is not None:
        os.utime(p, (mtime, mtime))
    return MS.Reader().read(str(p))


def notes_every(lines, start, every):
    """The supervisor's notes for *lines* written one per *every* seconds from *start*."""
    out, size = [], 0
    for i, x in enumerate(lines):
        size += len(x) + 1
        out.append((size, start + i * every))
    return out


@pytest.mark.parametrize("form", ["text", "json"])
def test_untimed_lines_take_their_arrival_time(tmp_path, form):
    lines = [f"train {i}/100" if form == "text" else json.dumps({"step": "train", "done": i, "total": 100})
             for i in range(1, 51)]
    st = fold(tmp_path, lines, notes_every(lines, T0, 10.0), mtime=T0 + 600)
    pg = MS.from_state(st, "running")
    assert pg["first_t"] == T0 and pg["last_t"] == T0 + 490
    assert pg["milestones"][0]["trace"][0] == (T0, 0.01)
    e = MS.eta_of(pg, "running", T0 + 491)
    assert e["how"] == "rate" and e["s"] == pytest.approx(500, rel=0.05)


def test_lines_after_the_last_note_take_the_files_time(tmp_path):
    lines = [f"train {i}/100" for i in range(1, 11)]
    st = fold(tmp_path, lines, notes_every(lines[:5], T0, 10.0), mtime=T0 + 99)
    assert st["last_t"] == T0 + 99 and st["first_t"] == T0


def test_untimed_steps_side_by_side_count_as_parallel(tmp_path):
    lines = ['{"parallel": true, "steps": ["node-01", "node-02", "node-03", "node-04"]}']
    for i in range(1, 41):
        lines += [f"node-01 {i}/40", f"node-02 {i}/40"]
    st = fold(tmp_path, lines, notes_every(lines, T0, 5.0), mtime=T0 + 1000)
    assert st["max_running"] == {"node-#": 2}
    e = MS.eta_of(MS.from_state(st, "running"), "running", T0 + 401)
    assert e and e["how"] != "line" and not e["partial"]


@pytest.mark.parametrize("form", ["text", "json"])
def test_without_notes_the_straight_line_from_the_start(tmp_path, form):
    """Jobs started before the supervisor noted arrival times (still running after an upgrade)."""
    lines = [f"train {i}/100" if form == "text" else json.dumps({"step": "train", "done": i, "total": 100})
             for i in range(1, 41)]
    pg = MS.from_state(fold(tmp_path, lines, mtime=T0 + 400), "running")
    assert pg["first_t"] is None
    assert MS.eta_of(pg, "running", T0 + 400) is None  # the start is not known: nothing to say
    pg["started"] = T0
    e = MS.eta_of(pg, "running", T0 + 400)
    assert e["how"] == "line" and e["s"] == pytest.approx(600) and e["hi"] is None
    assert MS.eta_text(e) == "eta ≥ 10m00s"  # steps were not declared: at least that
    assert MS.as_json(dict(pg, started=None), "running", T0, T0 + 400)["eta_basis"] == "line"
    assert MS.eta_of(dict(pg, fraction=0.01), "running", T0 + 400) is None  # too early to say
    assert MS.eta_of(pg, "running", T0 + 30) is None


def test_a_packed_jobs_notes_are_read(tmp_path):
    lines = [f"train {i}/100" for i in range(1, 31)]
    for name, text in (("progress.jsonl", "".join(x + "\n" for x in lines)),
                       (MS.TIMES, "".join(f"{s} {t}\n" for s, t in notes_every(lines, T0, 4.0)))):
        with gzip.open(tmp_path / (name + ".gz"), "wt") as f:
            f.write(text)
    st = MS.Reader().read(str(tmp_path / "progress.jsonl"))
    assert st["first_t"] == T0 and st["last_t"] == T0 + 116


@pytest.mark.parametrize("every", [60, 10, 2, 1])
def test_the_range_of_a_steady_job_does_not_depend_on_how_often_it_reports(every):
    run, frac = 9720.0, 0.6  # 60 % after 2.7 h: 6480 s left
    st = MS.new_state()
    n = int(run / every)
    for i in range(n + 1):
        MS.apply(st, {"step": "work", "done": frac * i / n, "total": 1, "t": T0 + i * every})
    tr = st["milestones"][0]["trace"]
    assert len(tr) <= MS.MAX_TRACE and tr[1][0] - T0 < run / 8  # spread over the run, not the last minutes
    e = forecast.job(MS.from_state(st, "running"), T0 + n * every + 0.1)
    for k in ("s", "lo", "hi"):
        assert e[k] == pytest.approx(6480, rel=0.03), (k, e)
    assert MS.eta_text(e) == "eta 1h48m"
    assert MS.eta_text(dict(e, partial=True)) == "eta ≥ 1h48m"  # the estimate, not the low end of its range


WRITER = ("import os, sys, time\n"
          "p = os.environ['NODUS_PROGRESS']\n"
          "for i in range(1, 11):\n"
          "    open(p, 'a').write(f'train {i}/20\\n')\n"
          "    time.sleep(0.6)\n"
          "time.sleep(float(sys.argv[1]))\n")


@pytest.mark.parametrize("tier", TIERS)
def test_the_supervisor_notes_when_untimed_lines_arrive(home, tier):
    st = Store(home)
    with nodus.JobManager(home, project="untimed", tier=tier):
        a = nodus.submit([sys.executable, "-c", WRITER, "60"], name="writer")
        b = nodus.submit(["true"], name="after", when=f"ok({int(a)})")
    times = os.path.join(st.attempt_dir(int(a), 1), MS.TIMES)
    assert wait_for(lambda: (MS.summary(st, int(a)) or {}).get("fraction") == 0.5, 30)
    time.sleep(2.5)  # one more note
    assert os.path.exists(times)
    pg = MS.summary(st, int(a))
    first, last = pg["first_t"], pg["last_t"]
    assert first is not None and 2.0 <= last - first < 9.0  # ten lines over about six seconds, noted every 2 s
    now = first + 70
    e = MS.eta_of(pg, "running", now)
    assert e and e["how"] == "rate"
    assert MS.start_eta(st, int(b), now) == pytest.approx(e["s"])
    shown = MS.as_json(pg, "running", st.refresh(int(a))["started"], now)
    assert shown["eta_s"] is not None and shown["eta_basis"] == "rate"
    api.cancel([int(a), int(b)], st)
