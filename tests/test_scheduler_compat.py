"""Several nodus versions may share a store (an upgrade while work exists). A job written by a
newer job schema must never be started, or ruled out, by an older admission pass."""

import json
import os

import nodus
from nodus import states as S
from nodus.scheduler import tick
from nodus.store import JOB_SCHEMA, SCHEMA, Store
from nodus.util import write_json_atomic

from .conftest import nodus as run_cli, wait_for


def test_a_job_from_a_newer_schema_waits_for_a_version_that_understands_it(home):
    st = Store(home)
    with nodus.JobManager(home, project="compat", tier="detached"):
        gate = nodus.submit(["sleep", "2"], name="gate")
        later = nodus.submit(["true"], name="later", after=gate)
        doomed = nodus.submit(["true"], name="doomed", when=f"failed({gate.id})")
    for j in (later.id, doomed.id):  # as if a newer nodus had submitted them
        path = os.path.join(st.job_dir(j), "spec.json")
        spec = json.load(open(path))
        write_json_atomic(path, dict(spec, schema=JOB_SCHEMA + 1))
    assert wait_for(lambda: st.refresh(gate.id)["state"] == S.SUCCEEDED, 20)
    tick(st)
    for j in (later.id, doomed.id):  # not started, and not ruled out though its condition is now false
        row = st.refresh(j)
        assert row["state"] == S.WAITING, row
        q = st.db.execute("SELECT queue FROM jobs WHERE id=?", (j,)).fetchone()["queue"]
        assert f"job schema {JOB_SCHEMA + 1}" in q, q
    # B21: shown as held, not queued (which means waiting for a slot), with the reason in JSON too
    ls = run_cli("ls", "-a", home=home, check=True).stdout
    assert [ln for ln in ls.splitlines() if " later " in ln][0].split()[1] == "held", ls
    shown = json.loads(run_cli("show", "--json", str(later.id), home=home, check=True).stdout)["status"]
    assert shown["waiting"] == "held" and f"job schema {JOB_SCHEMA + 1}" in shown["queue"]
    assert "  held       submitted by a newer nodus" in run_cli("show", str(later.id), home=home).stdout
    for j in (later.id, doomed.id):  # the version that understands them takes over
        path = os.path.join(st.job_dir(j), "spec.json")
        write_json_atomic(path, dict(json.load(open(path)), schema=SCHEMA))
    tick(st)
    assert wait_for(lambda: st.refresh(later.id)["state"] == S.SUCCEEDED, 20)
    assert st.refresh(doomed.id)["state"] == S.SKIPPED
