"""Resource limits on submit: --cpu-limit (whole tree), --memory-max, --cpus, --pin-cpus, and the
duration and size parsers every option uses."""

import json
import os
import sys

import pytest

from nodus import api
from nodus import states as S
from nodus.jobspec import SubmitError, check_limits, parse_cpu_list, submit_command, usable_cpus
from nodus.util import parse_duration, parse_size

from .conftest import HAS_SYSTEMD, TIERS, nodus

BURN = "while :; do :; done"


def sub(store, cmd, tier, **kw):
    return submit_command(store, cmd, tier=tier, project="lim", **kw)


@pytest.mark.parametrize("text,seconds", [
    ("90", 90), ("90s", 90), ("15m", 900), ("90min", 5400), ("2 hours", 7200), ("1.5h", 5400),
    ("1h30m", 5400), ("1 hour 30 minutes", 5400), ("3days", 259200), ("2d12h", 216000), ("1 week", 604800),
    ("01:30:00", 5400), ("05:30", 330), ("1-12:00:00", 129600), ("40h", 144000),
])
def test_durations_as_people_write_them(text, seconds):
    assert parse_duration(text) == seconds


@pytest.mark.parametrize("text", ["soon", "1x", "1:75", "", "h", "2 fortnights"])
def test_wrong_durations_are_refused_with_examples(text):
    with pytest.raises(ValueError, match="examples"):
        parse_duration(text)


@pytest.mark.parametrize("text,value", [
    ("8G", 8 * 1024 ** 3), ("8gb", 8 * 1024 ** 3), ("8 GiB", 8 * 1024 ** 3), ("512M", 512 * 1024 ** 2),
    ("1.5T", int(1.5 * 1024 ** 4)), ("4096", 4096), ("1k", 1024), ("50%", "50%"),
])
def test_sizes_as_people_write_them(text, value):
    assert parse_size(text) == value


def test_limits_are_checked_against_this_machine():
    usable = usable_cpus()
    assert parse_cpu_list("all") == usable and parse_cpu_list(str(usable[0])) == [usable[0]]
    assert check_limits(cpus=len(usable))["cpus"] == len(usable)  # the maximum is what the machine offers
    with pytest.raises(SubmitError, match="between 0.01 and"):
        check_limits(cpus=len(usable) + 1)
    with pytest.raises(SubmitError, match="not one you may use"):
        parse_cpu_list(f"0-{max(usable) + 1}")
    with pytest.raises(SubmitError, match="--pin-cpus 0-7"):
        check_limits(cpus="0-7")  # a list given as a count: points at the right option
    with pytest.raises(SubmitError, match="more than this machine has"):
        check_limits(memory_max="1P")
    with pytest.raises(SubmitError, match="at least 1 second"):
        check_limits(cpu_limit="0.2s")
    assert check_limits(cpu_limit="1 day 16 hours", memory_max="8G") == {"cpu_limit": 144000.0,
                                                                         "memory_max": 8 * 1024 ** 3}


@pytest.mark.parametrize("tier", TIERS)
def test_cpu_limit_counts_the_whole_tree(store, tier):
    # the main process only waits; two children (one orphaned into the supervisor) burn the budget
    jid = sub(store, f"( {BURN} ) & ( ( {BURN} ) & ) ; wait", tier, cpu_limit="3s", grace=1)
    res = api.wait([jid], store, timeout=60)[jid]
    assert res["state"] == S.TIMED_OUT, res
    ex = json.load(open(os.path.join(store.attempt_dir(jid, 1), "exit.json")))
    assert ex["termination"] == "cpu_limit"
    used = ex["limits"]["cpu_used_s"]
    assert 3 <= used < 3 + 2 * 1.5 + 1, used  # at most a check interval (1 s here) per busy core, plus the grace
    assert "CPU-time limit 3.0s reached" in res["evidence"][0]


@pytest.mark.parametrize("tier", TIERS)
def test_pin_cpus_reaches_grandchildren(store, tier):
    cpu = usable_cpus()[-1]
    code = "import os; print(sorted(os.sched_getaffinity(0)))"
    jid = sub(store, ["sh", "-c", f"sh -c '{sys.executable} -c \"{code}\"'"], tier, pin_cpus=str(cpu))
    assert api.wait([jid], store, timeout=30)[jid]["state"] == S.SUCCEEDED
    assert open(os.path.join(store.attempt_dir(jid, 1), "output.log")).read().strip() == f"[{cpu}]"


def test_memory_and_cpu_quota_need_systemd(store):
    with pytest.raises(SubmitError, match="need the systemd tier"):
        sub(store, ["true"], "detached", memory_max="100M")
    with pytest.raises(SubmitError, match="need the systemd tier"):
        sub(store, ["true"], "detached", cpus=1)


@pytest.mark.skipif(not HAS_SYSTEMD, reason="needs the systemd tier")
def test_memory_max_ends_failed_with_why(store):
    grab = f"{sys.executable} -c \"b=[bytearray(10 << 20) for _ in range(40)]; print('survived')\""
    jid = sub(store, grab, "systemd", memory_max="60M")
    res = api.wait([jid], store, timeout=60)[jid]
    assert res["state"] == S.FAILED, res
    assert "killed by the memory limit (60 MiB" in res["evidence"][0], res["evidence"]
    shown = json.loads(nodus("show", str(jid), "--json", home=store.home, check=True).stdout)
    assert shown["status"]["limits"]["memory_max"] == 60 * 1024 ** 2 and shown["status"]["limits"]["oom_kills"] >= 1


@pytest.mark.skipif(not HAS_SYSTEMD, reason="needs the systemd tier")
def test_cpus_is_a_quota(store):
    script = (f"for i in 1 2 3; do timeout 3 sh -c '{BURN}' & done; wait; "
              "cg=$(cut -d: -f3 /proc/self/cgroup); grep usage_usec /sys/fs/cgroup$cg/cpu.stat")
    jid = sub(store, script, "systemd", cpus=1)
    assert api.wait([jid], store, timeout=60)[jid]["state"] == S.SUCCEEDED
    usec = int(open(os.path.join(store.attempt_dir(jid, 1), "output.log")).read().split()[-1])
    assert usec / 1e6 < 3 * 1.3, usec  # three busy loops for 3 s held to about one CPU, not three


def test_limits_on_the_cli_and_kept_for_reruns(home):
    r = nodus("submit", "-n", "capped", "--tier", "detached", "--cpu-limit", "2 hours", "--pin-cpus", "all",
              "--json", "--", "true", home=home, check=True)
    jid = json.loads(r.stdout)["id"]
    nodus("wait", str(jid), home=home, check=True)
    shown = json.loads(nodus("show", str(jid), "--json", home=home, check=True).stdout)
    assert shown["spec"]["limits"]["cpu_limit"] == 7200 and shown["status"]["limits"]["pin_cpus"] == usable_cpus()
    assert "limits     cpu" in nodus("show", str(jid), home=home, check=True).stdout
    nodus("rerun", "--wait", str(jid), home=home, check=True)
    la = json.load(open(os.path.join(home, "jobs", str(jid), "attempts", "2", "launch.json")))
    assert la["limits"]["cpu_limit"] == 7200
    r = nodus("submit", "--cpus", "999", "--", "true", home=home)
    assert r.returncode == 2 and "between 0.01 and" in r.stderr
    plain = json.loads(nodus("submit", "--tier", "detached", "--json", "--", "true", home=home, check=True).stdout)
    assert "limits" not in json.loads(nodus("show", str(plain["id"]), "--json", home=home, check=True).stdout)["spec"]


def test_limits_in_flows(store, tmp_path):
    from nodus.jobspec import submit_flow
    fid = submit_flow(store, {"name": "f", "defaults": {"cpu_limit": "1h"},
                              "task": [{"name": "a", "cmd": ["true"], "pin_cpus": "all"}]},
                      cwd=str(tmp_path), tier="detached")
    (kid,) = store.children(fid)
    assert store.spec(kid)["limits"] == {"cpu_limit": 3600.0, "pin_cpus": usable_cpus()}


def test_jobs_with_limits_are_held_by_older_versions(store):
    """0.2.0a4 would start a job without its limits; job schema 2 makes it leave the job waiting."""
    from nodus.store import JOB_SCHEMA, SCHEMA
    limited = sub(store, ["true"], "detached", cpu_limit="1h")
    plain = sub(store, ["true"], "detached")
    assert store.spec(limited)["schema"] == 2 == JOB_SCHEMA and store.spec(plain)["schema"] == SCHEMA == 1
