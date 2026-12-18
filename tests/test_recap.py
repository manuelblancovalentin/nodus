"""While you were away: `nodus recap` and the panel's summary on opening."""

import json
import time

from nodus import recap as RC
from nodus import states as S
from nodus.jobspec import submit_command

from .conftest import nodus as cli, wait_for
from .test_tui import drive


def ended(store, cmd, name):
    j = submit_command(store, cmd, tier="detached", project="rc", name=name)
    assert wait_for(lambda: store.refresh(j)["state"] in S.TERMINAL, 20)
    return j


def test_recap_groups_what_ended_since_last_look(store):
    RC.mark_seen(store.home, time.time() - 5)
    ok = ended(store, ["true"], "good")
    bad = ended(store, ["false"], "bad")
    run = submit_command(store, ["sleep", "30"], tier="detached", project="rc", name="busy")
    out = json.loads(cli("recap", "--json", home=store.home, check=True).stdout)
    assert [i["id"] for i in out["succeeded"]] == [ok]
    assert [i["id"] for i in out["failed"]] == [bad] and out["failed"][0]["state"] == S.FAILED
    assert run in [i["id"] for i in out["running"]]
    again = json.loads(cli("recap", "--json", home=store.home, check=True).stdout)
    assert again["succeeded"] == [] and again["failed"] == []  # looking counts as seen
    text = cli("recap", "--since", "1h", "--keep", home=store.home, check=True).stdout
    assert "1 completed" in text and "good#" in text and "bad#" in text and "failed" in text
    from nodus import api
    api.cancel([run], store)


def test_panel_shows_the_recap_once_and_any_key_closes_it(store):
    RC.mark_seen(store.home, time.time() - 5)
    for i in range(12):
        ended(store, ["true"], f"job{i:02d}")

    async def steps(app, pilot):
        await pilot.pause(0.3)
        shown = type(app.screen).__name__
        text = " ".join(str(w.render()) for w in app.screen.query(".recap_col"))
        await pilot.press("x")
        await pilot.pause(0.1)
        return shown, text, type(app.screen).__name__

    shown, text, after = drive(store, steps, recap=True)
    assert shown == "Recap" and "Completed (12)" in text and "and 4 more" in text and after != "Recap"
    assert RC.last_seen(store.home) > time.time() - 30

    async def nothing_new(app, pilot):
        await pilot.pause(0.3)
        return type(app.screen).__name__

    assert drive(store, nothing_new, recap=True) != "Recap"


def test_first_open_and_read_only_show_nothing_and_record_nothing(store, monkeypatch):
    ended(store, ["true"], "x")

    async def steps(app, pilot):
        await pilot.pause(0.3)
        return type(app.screen).__name__

    monkeypatch.setenv("NODUS_READ_ONLY", "1")
    assert drive(store, steps, recap=True) != "Recap" and RC.last_seen(store.home) is None
