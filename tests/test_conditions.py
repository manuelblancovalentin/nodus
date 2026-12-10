import pytest

from nodus import conditions as C

OK, FAIL, RUN, WAIT = ("succeeded", True), ("failed", True), ("running", True), ("waiting", False)


def ev(text, states, now=None):
    return C.evaluate(C.parse(text, now=0), lambda i: states[i], now=now)


@pytest.mark.parametrize("text,states,expected", [
    ("ok(1) && ok(2)", {1: OK, 2: OK}, True),
    ("ok(1) && ok(2)", {1: OK, 2: RUN}, None),
    ("ok(1) && ok(2)", {1: FAIL, 2: RUN}, False),  # AND gives up early
    ("ok(1) || ok(2)", {1: RUN, 2: OK}, True),  # OR fires early
    ("ok(1) || ok(2)", {1: FAIL, 2: RUN}, None),
    ("ok(1) || ok(2)", {1: FAIL, 2: FAIL}, False),
    ("ok(1) ^ ok(2)", {1: OK, 2: FAIL}, True),
    ("ok(1) ^ ok(2)", {1: OK, 2: OK}, False),
    ("ok(1) ^ ok(2)", {1: OK, 2: RUN}, None),  # XOR needs both
    ("!ok(1)", {1: FAIL}, True),
    ("!ok(1)", {1: RUN}, None),
    ("failed(1)", {1: OK}, False),
    ("done(1)", {1: FAIL}, True),
    ("started(1)", {1: RUN}, True),
    ("started(1)", {1: WAIT}, None),
    ("started(1)", {1: ("cancelled", False)}, False),
    ("ok(1) and not (failed(2) or ok(3))", {1: OK, 2: OK, 3: FAIL}, True),
    ("true || ok(1)", {1: RUN}, True),
])
def test_kleene(text, states, expected):
    assert ev(text, states) is expected


def test_precedence():
    n = C.parse("ok(1) || ok(2) ^ ok(3) && ok(4)")
    assert C.unparse(n) == "ok(1) || (ok(2) ^ (ok(3) && ok(4)))"


def test_time_atoms():
    n = C.parse('after("2030-01-01 00:00") && before("2031-01-01")')
    t = C.time_atoms(n)
    assert len(t) == 2 and t[0].when < t[1].when
    assert C.evaluate(n, None, now=t[0].when - 1) is None
    assert C.evaluate(n, None, now=t[0].when + 1) is True
    assert C.evaluate(n, None, now=t[1].when + 1) is False


def test_time_of_day_is_next_occurrence():
    now = 1_700_000_000.0
    t = C.parse_time("00:00", now)
    assert now < t <= now + 86400


def test_roundtrip_and_resolve():
    n = C.parse("ok(train) && !failed(prep)")
    r = C.resolve(n, lambda ref: {"train": [5, 6], "prep": [4]}[ref])
    assert C.unparse(r) == "(ok(5) && ok(6)) && !failed(4)"
    assert C.unparse(C.parse(C.unparse(r))) == C.unparse(r)


@pytest.mark.parametrize("bad", ["", "ok(", "ok(1) &&", "foo(1)", "ok(1) ok(2)", "ok()", "(ok(1)", "after(nope)"])
def test_errors(bad):
    with pytest.raises(C.ConditionError):
        C.parse(bad)


def test_blames_failure():
    states = {1: FAIL, 2: OK}
    lk = lambda i: states[i]  # noqa: E731
    assert C.blames_failure(C.parse("ok(1) && ok(2)"), lk)
    assert not C.blames_failure(C.parse("failed(2)"), lk)  # branch not taken
    assert not C.blames_failure(C.parse("!ok(2)"), lk)
