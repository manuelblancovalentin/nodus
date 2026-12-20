"""Metrics and convergence (issue #5): named numbers over time, specs with a direction, target and
plateau rule, the plateau() and metric() conditions, hidden views, and 0.3.0 compatibility."""

import json
import random

import pytest

from nodus import blinded
from nodus import conditions as C
from nodus import metrics as MT
from nodus import milestones as MS
from nodus import states as S
from nodus.jobspec import SubmitError, submit_command
from nodus.store import job_schema

from .compat import milestones_0_3_0 as OLD
from .conftest import TIERS, nodus as cli, wait_for


def fold(points, spec=None, name="loss", t0=1_800_000_000.0, dt=1.0):
    """Fold values as a job would report them; returns the public metric."""
    st = MS.new_state({name: MT.parse_spec(spec)[1]} if spec else None)
    for i, v in enumerate(points):
        MS.apply(st, {"metric": name, "value": v, "t": t0 + i * dt})
    return st["metrics"][name], st


def plateau_point(points, spec):
    m, _ = fold(points, spec)
    return m["plateau_reached_n"]


# --------------------------------------------------------------------------- specs


@pytest.mark.parametrize("text,name,spec", [
    ("loss:min", "loss", {"goal": "min", "target": None, "plateau": None, "smooth": 1}),
    ("val_acc:max,target=0.95", "val_acc", {"goal": "max", "target": 0.95, "plateau": None, "smooth": 1}),
    ("loss:min,plateau=0.1%/20,smooth=5", "loss", {"goal": "min", "target": None, "plateau": "0.1%/20", "smooth": 5}),
    ("lr", "lr", {"goal": None, "target": None, "plateau": None, "smooth": 1}),
])
def test_specs_parse(text, name, spec):
    assert MT.parse_spec(text) == (name, spec)
    assert MT.parse_spec(MT.spec_text(name, spec)) == (name, spec)


@pytest.mark.parametrize("text", ["loss:sideways", "loss:target=1", "loss:min,plateau=1%", "loss:min,plateau=1%/1",
                                  "loss:min,plateau=1%/5000", "loss:min,smooth=0", "loss:min,colour=red", ":min",
                                  "my loss:min"])
def test_bad_specs_are_refused(text):
    with pytest.raises(MT.SpecError):
        MT.parse_spec(text)


# --------------------------------------------------------------------------- the issue's cases


def test_1_plateau_on_1_over_t_where_the_rule_predicts():
    """1/t: the best improves by 20/k over 20 points, < 0.1% first after k = 20000 (5%: k = 400)."""
    assert abs(plateau_point([1 / k for k in range(1, 20101)], "loss:min,plateau=0.1%/20") - 20001) <= 1
    assert abs(plateau_point([1 / k for k in range(1, 601)], "loss:min,plateau=5%/20") - 401) <= 1


def test_2_noise_and_smoothing():
    """Noise moves the plateau a little (both ways); a single lucky outlier, which a best-so-far rule
    would take for a plateau, is ignored with smooth=W."""
    exact = 401
    for seed in range(10):
        rnd = random.Random(seed)
        noisy = [1 / k * (1 + rnd.gauss(0, 0.002)) for k in range(1, 801)]
        assert 0.85 * exact <= plateau_point(noisy, "loss:min,plateau=5%/20,smooth=5") <= 1.1 * exact
    curve = [1 / k for k in range(1, 801)]
    curve[150] *= 0.7  # one lucky value, 30 % below the curve
    early = plateau_point(curve, "loss:min,plateau=5%/20")
    assert early < 200  # taken for a plateau: the best stayed flat while the curve caught up
    assert abs(plateau_point(curve, "loss:min,plateau=5%/20,smooth=5") - exact) <= 3


def test_3_error_count_stuck_above_its_target():
    m, _ = fold([5000, 300, 40, 12, 12, 12, 12, 12], "errors:min,target=0,plateau=0/3", name="errors")
    assert m["plateau_reached_at"] is not None and m["target_reached_at"] is None
    assert "plateau above target" in MT.text("errors", MT.public(m))


def test_4_estimate_follows_the_trend_and_is_unknown_when_flat_or_rising():
    falling = [1.0 - 0.01 * i for i in range(30)]  # 0.01 per second toward 0.5
    m, _ = fold(falling, "gap:min,target=0.5", name="gap")
    assert m["target_eta_s"] == pytest.approx((falling[-1] - 0.5) / 0.01, rel=1e-6)
    assert "target 0.5 in ~" in MT.text("gap", MT.public(m))
    m, _ = fold(falling + [falling[-1]] * 25, "gap:min,target=0.5", name="gap")
    assert m["target_eta_s"] is None and "eta unknown" in MT.text("gap", MT.public(m))
    m, _ = fold(falling + [0.9, 1.0, 1.1] * 10, "gap:min,target=0.5", name="gap")
    assert m["target_eta_s"] is None


def test_5_long_series_are_thinned_but_best_and_last_stay_exact(tmp_path):
    rnd = random.Random(5)
    vals = [rnd.uniform(0, 1) for _ in range(1000)]
    m, _ = fold(vals, "x:min", name="x", dt=0.01)
    assert m["n"] == 1000 and m["last"] == vals[-1] and m["best"] == min(vals)
    assert m["low"] == min(vals) and m["high"] == max(vals)
    assert len(m["series"]) <= MT.MAX_SERIES
    assert min(p[1] for p in m["series"]) == min(vals) and max(p[2] for p in m["series"]) == max(vals)
    p = tmp_path / "progress.jsonl"
    p.write_text('{"metric_spec": "x", "goal": "min"}\n')
    r = MS.Reader()
    for i, v in enumerate(vals):  # followed as it grows ...
        with open(p, "a") as f:
            f.write(json.dumps({"metric": "x", "value": v, "t": i * 0.01}) + "\n")
        if i % 97 == 0:
            r.read(str(p))
    followed = r.read(str(p))["metrics"]["x"]
    again = MS.Reader().read(str(p))["metrics"]["x"]  # ... and read again from scratch
    assert MT.public(followed) == MT.public(again)


def test_7_fraction_metric_and_plateau_together():
    st = MS.new_state({"loss": MT.parse_spec("loss:min,plateau=5%/20")[1]})
    for k in range(1, 501):
        MS.apply(st, {"metric": "loss", "value": 1 / k, "t": float(k)})
        if k % 50 == 0:
            MS.apply(st, {"step": "epochs", "done": k, "total": 500, "t": float(k)})
    assert MS.primary_of(st) == "loss" and MS.overall(st) == 1.0
    pg = {"fraction": 1.0, "milestones": [], "message": None, "checks": [], "updated": 1.0,
          "metrics": {k: MT.public(m) for k, m in st["metrics"].items()}, "primary": "loss"}
    js = MS.as_json(pg, S.SUCCEEDED, 0.0, 600.0)
    assert js["fraction"] == 1.0 and js["metrics"]["loss"]["plateau_reached_at"] is not None
    assert js["primary"] == "loss" and len(js["metrics"]["loss"]["series"]) == 500
    assert "series" not in MS.as_json(pg, S.SUCCEEDED, 0.0, 600.0, series=False)["metrics"]["loss"]
    assert MS.primary_text(pg, 600.0).startswith("loss 0.002 · plateau since ")


def test_9_older_readers_ignore_metric_lines():
    for line in ["metric loss=0.231", '{"metric": "loss", "value": 0.231}',
                 '{"metric_spec": "loss", "goal": "min", "target": 0.05, "plateau": "0.1%/20"}']:
        ev = OLD.parse_line(line)
        st = OLD.new_state()
        if ev is not None:
            OLD.apply(st, ev)
        assert not st["milestones"] and OLD.overall(st) is None, line
    assert MS.parse_line("metric loss=0.231") == {"metric": "loss", "value": 0.231}


def test_budget_plus_best():
    st = MS.new_state({"best_val_loss": MT.parse_spec("best_val_loss:min")[1]})
    MS.apply(st, {"step": "trials", "done": 37, "total": 200})
    MS.apply(st, {"metric": "best_val_loss", "value": 0.081})
    pg = {"metrics": {k: MT.public(m) for k, m in st["metrics"].items()}}
    assert MS.best_text(pg) == "best 0.081"


def test_a_spec_from_the_job_wins_over_submit():
    st = MS.new_state({"loss": MT.parse_spec("loss:max")[1]})
    MS.apply(st, {"metric_spec": "loss", "goal": "min"})
    for v in (3, 1, 2):
        MS.apply(st, {"metric": "loss", "value": v, "t": 1.0})
    assert st["metrics"]["loss"]["best"] == 1 and st["metrics"]["loss"]["spec_source"] == "job"


# --------------------------------------------------------------------------- the language


def look(states, metrics):
    f = lambda j: states[j]  # noqa: E731

    def progress(j, a):
        m = metrics.get((j, a.name))
        if a.func == "plateau":
            return bool(m and m.get("plateau_reached_at") is not None)
        return MT.has_reached(m, a.op, a.value)
    f.progress = progress
    return f


def test_metric_comparisons_mean_has_been():
    m, _ = fold([0.5, 0.04, 0.3], "loss:min")
    for text, want in (("< 0.05", True), ("<= 0.04", True), ("< 0.04", False), ("> 0.4", True), (">= 0.6", False)):
        node = C.parse(f'metric(1, "loss") {text}')
        running = C.evaluate(node, look({1: (S.RUNNING, True)}, {(1, "loss"): m}))
        ended = C.evaluate(node, look({1: (S.SUCCEEDED, True)}, {(1, "loss"): m}))
        assert running is (True if want else None) and ended is want, text


def test_plateau_and_metric_parse_and_unparse():
    node = C.parse('plateau(train, "loss") && metric(train, "loss")<0.05 || metric(train, "acc") >= 9e-1')
    r = C.resolve(node, lambda ref: [7])
    text = C.unparse(r)
    assert text == '(plateau(7, "loss") && metric(7, "loss") < 0.05) || metric(7, "acc") >= 0.9'
    assert C.unparse(C.parse(text)) == text
    assert job_schema({"when": text}) == 4
    for bad in ('metric(1, "loss")', 'metric(1, "loss") < x', 'metric(1, "loss") < ', 'plateau(1)'):
        with pytest.raises(C.ConditionError):
            C.parse(bad)


# --------------------------------------------------------------------------- with real jobs


def sub(store, cmd, when=None, tier="detached", **kw):
    return submit_command(store, cmd, tier=tier, project="metrics", when=[when] if when else [], **kw)


TRAIN = ("import nodus, time\n"
         "for k in range(1, 1201):\n"
         "    nodus.metric('loss', 1 / k)\n"
         "    time.sleep(0.005)\n"
         "time.sleep(2)\n")


@pytest.mark.parametrize("tier", TIERS)
def test_6_evaluation_starts_at_the_plateau(store, tier):
    import sys

    train = sub(store, [sys.executable, "-c", TRAIN], tier=tier, metric_spec="loss:min,plateau=5%/20")
    ev = sub(store, ["true"], when=f'plateau({train}, "loss")', tier=tier)
    export = sub(store, ["true"], when=f'metric({train}, "loss") < 0.01', tier=tier)
    never = sub(store, ["true"], when=f'metric({train}, "loss") < 0.0001', tier=tier)
    flat = sub(store, [sys.executable, "-c", "import nodus\nfor k in range(1, 30): nodus.metric('loss', 1 / k)"],
               tier=tier, metric_spec="loss:min,plateau=0.01%/50")
    no_plateau = sub(store, ["true"], when=f'plateau({flat}, "loss")', tier=tier)
    assert wait_for(lambda: store.refresh(ev)["state"] == S.SUCCEEDED, 40)
    assert store.refresh(train)["state"] in S.LAUNCHED  # started while training still ran
    assert wait_for(lambda: store.refresh(export)["state"] == S.SUCCEEDED, 40)
    assert wait_for(lambda: store.refresh(never)["state"] == S.SKIPPED, 40)
    assert wait_for(lambda: store.refresh(no_plateau)["state"] == S.SKIPPED, 40)


def test_submit_specs_cli_and_hidden_views(store):
    import sys

    with pytest.raises(SubmitError, match="metric_spec"):
        sub(store, ["true"], metric_spec="loss:sideways")
    j = sub(store, [sys.executable, "-c", "import nodus, time\nnodus.metric_spec('acc', 'max')\n"
                    "[nodus.metric('acc', v) for v in (0.5, 0.9, 0.7)]\ntime.sleep(30)"],
            metric_spec=["loss:min", "acc:min"])
    assert set(store.spec(j)["metric_specs"]) == {"loss", "acc"}
    assert wait_for(lambda: ((MS.summary(store, j) or {}).get("metrics", {}).get("acc") or {}).get("n") == 3, 20)
    shown = cli("show", str(j), home=store.home, check=True).stdout
    assert "metric     acc 0.7 (best 0.9)" in shown and "from job" in shown
    js = json.loads(cli("show", str(j), "--json", home=store.home, check=True).stdout)["progress"]["metrics"]["acc"]
    assert js["best"] == 0.9 and js["goal"] == "max" and len(js["series"]) == 3
    ls = json.loads(cli("ls", "--json", home=store.home, check=True).stdout)
    assert "series" not in next(r for r in ls if r["id"] == j)["progress"]["metrics"]["acc"]
    # progress-only: that a metric is reported, never its values
    po = cli("--progress-only", "show", str(j), home=store.home, check=True).stdout
    assert "acc: reported, 3 points" in po and "0.9" not in po and "0.7" not in po
    pj = json.loads(cli("--progress-only", "show", str(j), "--json", home=store.home, check=True).stdout)
    assert pj["progress"]["metrics"]["acc"] == {"n": 3, "last_at": pj["progress"]["metrics"]["acc"]["last_at"],
                                                "hidden": True}
    # blinded: nothing of metrics at all
    rows = blinded.view(store.home)
    assert all(r["progress"] is None and r["done"] is None for r in rows)
    assert "acc" not in blinded.render(rows, 0.0)
    from nodus import api
    api.cancel([j], store)


def test_cli_metric_reports(store, monkeypatch, tmp_path):
    p = tmp_path / "progress.jsonl"
    monkeypatch.setenv("NODUS_PROGRESS", str(p))
    for args in (["--metric", "loss"], ["--metric", "my loss=1"], ["--metric", "loss=x"],
                 ["--metric-spec", "loss:sideways"]):
        assert cli("progress", *args).returncode != 0, args
    assert not p.exists()
    cli("progress", "--metric-spec", "loss:min,plateau=1%/5", "--metric", "loss=0.5", "--metric", "acc=0.1",
        check=True)
    st = MS.Reader().read(str(p))
    assert st["metrics"]["loss"]["spec"]["plateau"] == "1%/5" and st["metrics"]["acc"]["last"] == 0.1


def test_python_metric_helpers(tmp_path, monkeypatch):
    import nodus

    assert nodus.metric("loss", 1.0) is False  # outside a job: nothing
    p = tmp_path / "progress.jsonl"
    monkeypatch.setenv("NODUS_PROGRESS", str(p))
    nodus.metric_spec("loss:min,target=0.1")
    nodus.metric_spec("acc", "max", plateau="1%/10", smooth=3)
    nodus.metric("loss", 0.5)
    with pytest.raises(ValueError):
        nodus.metric("loss", "low")
    with pytest.raises(MT.SpecError):
        nodus.metric_spec("loss", "sideways")
    st = MS.Reader().read(str(p))
    assert st["metric_specs"]["acc"][0]["smooth"] == 3 and st["metrics"]["loss"]["spec"]["target"] == 0.1
    from nodus.session import Job
    assert C.unparse(C.parse(f'plateau({Job(3, object())}, "loss")')) == 'plateau(3, "loss")'


def test_flow_metric_spec(store):
    from nodus.jobspec import submit_flow
    fid = submit_flow(store, """
[[task]]
name = "train"
cmd = ["true"]
metric_spec = ["loss:min,plateau=1%/10", "acc:max"]
""", project="metrics", tier="detached")
    task = store.db.execute("SELECT id FROM jobs WHERE parent=?", (fid,)).fetchone()["id"]
    assert set(store.spec(task)["metric_specs"]) == {"loss", "acc"}
