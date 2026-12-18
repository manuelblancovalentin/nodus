"""`nodus stats --hist`: distributions of finished jobs per group."""

import json

import pytest

from nodus import histograms as HG
from nodus import states as S
from nodus.jobspec import submit_command

from .conftest import nodus as cli, wait_for


def test_bins_counts_and_quantiles():
    e = HG.edges([1, 10, 100, 1000], log=True, n=3)
    assert [round(x) for x in e] == [1, 10, 100, 1000]
    assert HG.counts([1, 5, 10, 50, 1000], e) == [3, 1, 1]
    assert HG.quantile([1, 2, 3, 4], 0.5) == 2.5
    assert HG.edges([], log=True) == [0.0, 1.0]
    assert HG.edges([5, 5], log=False)[0] == 5


@pytest.fixture
def finished(store):
    jobs = []
    for project, cmd in (("alpha", ["true"]), ("alpha", ["sleep", "1"]), ("alpha", ["false"]),
                         ("beta", ["sh", "-c", "x=0; while [ $x -lt 200000 ]; do x=$((x+1)); done"])):
        jobs.append(submit_command(store, cmd, tier="detached", project=project, tags=["t1"]))
    assert wait_for(lambda: all(store.refresh(j)["state"] in S.TERMINAL for j in jobs), 60)
    return jobs


def test_histograms_per_project(store, finished):
    rep = json.loads(cli("stats", "--hist", "wall", "--json", home=store.home, check=True).stdout)
    groups = {g["group"]: g for g in rep["groups"]}
    assert groups["alpha"]["n"] == 3 and groups["beta"]["n"] == 1
    assert sum(groups["alpha"]["counts"]) == 3 and len(rep["edges"]) == 9
    text = cli("stats", "--hist", "cpu", "--by", "all", home=store.home, check=True).stdout
    assert "CPU time" in text and "4 jobs" in text and "median" in text


def test_outcome_gives_success_rates(store, finished):
    rep = json.loads(cli("stats", "--hist", "outcome", "--json", home=store.home, check=True).stdout)
    alpha = next(g for g in rep["groups"] if g["group"] == "alpha")
    assert (alpha["succeeded"], alpha["failed"]) == (2, 1) and round(alpha["success_rate"], 2) == 0.67
    text = cli("stats", "--hist", "outcome", "--by", "tag", home=store.home, check=True).stdout
    assert "t1" in text and "75%" in text


@pytest.mark.parametrize("metric", ["mem", "eff", "wait"])
def test_every_metric_renders(store, finished, metric):
    out = cli("stats", "--hist", metric, home=store.home, check=True).stdout
    assert HG.METRICS[metric][3].split(":")[0] in out


def test_hist_with_nothing_finished(store):
    assert "no finished jobs" in cli("stats", "--hist", "wall", home=store.home, check=True).stdout
