"""The Python API: JobManager / Project / Scope contexts, Job handles, composable conditions."""

import pytest

import nodus
from nodus import JobManager, Project, Scope
from nodus import states as S


@pytest.fixture
def jm(home):
    m = JobManager(home, tier="detached")
    yield m
    m.close()


def test_contexts_set_project_scope_and_defaults(jm):
    with jm, Project("vision", tags=["v3"]):
        with Scope("sweep", time_limit="1h", env={"FOO": "1"}):
            with Scope("lr"):
                a = nodus.submit(["sh", "-c", 'echo "$FOO"'], name="prep", tags=["x"])
    sp = a.spec
    assert (sp["project"], sp["scope"], sp["name"]) == ("vision", "sweep::lr", "prep")
    assert sp["tags"] == ["v3", "x"] and sp["time_limit"] == 3600
    assert a.wait()["state"] == S.SUCCEEDED
    assert a.logs() == "1\n"
    assert repr(a).startswith(f"Job({int(a)}, 'vision::sweep::lr::prep'")


def test_operators_build_conditions(jm):
    with jm, Project("p"):
        a = nodus.submit(["true"], name="a")
        b = nodus.submit(["false"], name="b")
        c = nodus.submit(["true"], name="c", when=a & ~b)          # ok(a) && !ok(b)
        d = nodus.submit(["true"], name="d", when=c.done | b.failed)
        e = nodus.submit(["true"], name="e", when=a ^ b)           # exactly one succeeded
        f = nodus.submit(["true"], name="f", when=a & b)           # cannot hold: b failed
        g = nodus.submit(["true"], name="g", when=[a, "failed(b)"])  # list = AND; strings work
        res = nodus.wait([c, d, e, f, g], timeout=30)
    assert [res[j]["state"] for j in (c, d, e, f)] == [S.SUCCEEDED] * 3 + [S.DEPENDENCY_FAILED]
    assert res[g]["state"] == S.SUCCEEDED
    assert c.spec["when"] == f"ok({a}) && !ok({b})"


def test_word_helpers_and_time(jm):
    with jm, Project("p"):
        a = nodus.submit(["true"], name="a")
        b = nodus.submit(["true"], when=nodus.AND(a, nodus.NOT(nodus.failed(a)), nodus.after("2000-01-01")))
        assert b.wait(timeout=30)["state"] == S.SUCCEEDED
        late = nodus.submit(["true"], when=a & nodus.before("2000-01-01"))
        assert late.wait(timeout=30)["state"] == S.SKIPPED


def test_and_or_not_keywords_are_refused(jm):
    with jm, Project("p"):
        a = nodus.submit(["true"])
        b = nodus.submit(["true"])
        with pytest.raises(TypeError, match="&"):
            a and b  # noqa: B018
        with pytest.raises(TypeError, match="&"):
            if a.ok:
                pass
        nodus.wait([a, b])


def test_scope_lookup_walks_outwards(jm):
    with jm, Project("p"):
        root = nodus.submit(["true"], name="setup")
        with Scope("outer"):
            outer = nodus.submit(["true"], name="data")
            with Scope("inner"):
                assert nodus.job("data") == outer          # found in an enclosing scope
                assert nodus.job("setup") == root          # ... up to the project root
                inner = nodus.submit(["true"], name="data")
                assert nodus.job("data") == inner          # the closest scope wins
                assert nodus.job("p::outer::data") == outer  # explicit path
                x = nodus.submit(["true"], when="ok(data) && ok(setup)")
                assert x.spec["when"] == f"ok({inner}) && ok({root})"
        nodus.wait(nodus.jobs(), timeout=30)
        assert {int(j) for j in nodus.jobs(scope="outer")} == {outer, inner, x}


def test_job_is_an_int_and_api_is_backwards_compatible(jm):
    with jm:
        a = nodus.submit(["true"], project="p")
        assert isinstance(a, int) and a == int(a)
        assert nodus.wait([a])[a]["state"] == S.SUCCEEDED
        assert nodus.status(int(a))["state"] == S.SUCCEEDED


def test_flow_from_dict_with_external_dependency(jm):
    with jm, Project("p"):
        prep = nodus.submit(["true"], name="prep")
        f = nodus.flow({"name": "sweep", "max_parallel": 2, "task": [
            {"name": "train", "cmd": "echo {lr}", "matrix": {"lr": [1, 2, 3]}, "after": ["prep"]},
            {"name": "report", "cmd": ["true"], "when": "done(train)"}]})
        st = f.wait(timeout=60)
        assert st["state"] == S.SUCCEEDED and len(f.children()) == 4
        assert int(nodus.job("sweep/report")) == int(f.children()[-1])
        r = nodus.submit(["true"], when=nodus.job("sweep/report") & prep)
        assert r.wait(timeout=30)["state"] == S.SUCCEEDED


def test_cancel_and_unknown_default(jm):
    with jm, Project("p"):
        a = nodus.submit(["sleep", "30"], grace=1)
        a.cancel()
        assert a.wait(timeout=30)["state"] == S.CANCELLED
        with pytest.raises(TypeError, match="unknown default"):
            nodus.submit(["true"], bogus=1)
        with pytest.raises(TypeError, match="unknown default"):
            Project("q", bogus=1)


def test_public_names_never_shadow_modules():
    """`from . import x` inside nodus resolves the package attribute first, and the lazy
    __getattr__ would hand back the public function instead of the module x."""
    import pkgutil

    import nodus as pkg

    modules = {m.name for m in pkgutil.iter_modules(pkg.__path__)}
    assert not modules & set(pkg.__all__), modules & set(pkg.__all__)
