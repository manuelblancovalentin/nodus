"""Being told a job ended: `wait --tree`, `wait --any`, and `submit --on-end`."""

import json
import os

from nodus import states as S

from .conftest import nodus as cli, wait_for


def _id(r):
    return json.loads(r.stdout)["id"]


def submit(home, *args):
    return _id(cli("submit", "--json", "--tier", "detached", *args, home=home, check=True))


def test_wait_tree_waits_for_everything_downstream(home):
    a = submit(home, "-n", "a", "--", "true")
    b = submit(home, "-n", "b", "--when", f"ok({a})", "--", "sleep", "1")
    c = submit(home, "-n", "c", "--when", f"ok({b})", "--", "sh", "-c", "exit 3")
    r = cli("wait", "--tree", "--json", str(a), home=home, timeout=60)
    res = json.loads(r.stdout)
    assert set(map(int, res)) == {a, b, c}
    assert res[str(c)]["state"] == S.FAILED and r.returncode == 3  # the first that did not succeed


def test_wait_any_returns_when_the_first_ends(home):
    slow = submit(home, "--", "sleep", "60")
    quick = submit(home, "--", "sh", "-c", "exit 4")
    r = cli("wait", "--any", "--json", str(slow), str(quick), home=home, timeout=30)
    res = json.loads(r.stdout)
    assert res[str(quick)]["state"] == S.FAILED and res[str(slow)]["state"] == S.RUNNING
    assert r.returncode == 4
    cli("cancel", str(slow), home=home, check=True)


def test_on_end_runs_once_however_the_job_ends(home, tmp_path):
    for i, cmd in enumerate((["true"], ["sh", "-c", "exit 2"])):
        out = tmp_path / f"ended-{i}"
        r = cli("submit", "--json", "--tier", "detached", "-n", f"job{i}", "--on-end",
                f'echo "$NODUS_ENDED_JOB" >> {out}', "--", *cmd, home=home, check=True)
        jid = _id(r)
        assert "runs --on-end" in r.stderr
        assert wait_for(lambda out=out, jid=jid: out.exists() and out.read_text().strip() == str(jid), 30)
    hooks = json.loads(cli("ls", "-a", "--json", home=home, check=True).stdout)
    names = {h["name"]: h for h in hooks}
    assert names["job0.on-end"]["state"] == S.SUCCEEDED and names["job1.on-end"]["state"] == S.SUCCEEDED
    assert os.path.getsize(tmp_path / "ended-1") == len(f"{jid}\n")  # once


def test_panel_bell_rings_once_for_jobs_that_end(store):
    from nodus.jobspec import submit_command

    from .test_tui import drive

    async def steps(app, pilot):
        rings = []
        app.bell = lambda: rings.append(1)
        assert app.bell_on_end
        jid = submit_command(store, ["true"], tier="detached", project="bell")
        for _ in range(40):
            await pilot.pause(0.25)
            if rings:
                break
        await pilot.pause(1.0)
        return jid, len(rings)

    jid, rings = drive(store, steps, bell=True)
    assert rings == 1
