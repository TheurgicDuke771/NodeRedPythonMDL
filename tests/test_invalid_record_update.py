# pylint: disable=redefined-outer-name,unused-argument,protected-access,import-outside-toplevel,line-too-long,use-implicit-booleaness-not-comparison
# (pytest fixtures are injected by parameter name, tests poke at module internals, and the data tables are wide)
"""mdl_invalid_record_update: runs as a script, so each test runs it with a fake site."""

import os
import runpy
import time

import curl_cffi.requests as cffi
import pytest

from helpers import FakeSession
from mdl_psql import inset_into_db

SCRIPT = os.path.join(os.path.dirname(__file__), "..", "python_scripts", "mdl_invalid_record_update.py")


def run_script(monkeypatch, session, *args):
    monkeypatch.setattr(cffi, "Session", lambda **kw: session)
    monkeypatch.setattr(time, "sleep", lambda s: None)
    monkeypatch.setattr("sys.argv", ["mdl_invalid_record_update.py", *args])
    runpy.run_path(SCRIPT, run_name="__main__")


def age(db, table, ids, days):
    db.q(f"UPDATE {table} SET checked_ts = now() - make_interval(days => %s) WHERE id = ANY(%s)", (days, ids))


def url(i):
    return f"https://mydramalist.com/{i}-show-{i}"


def test_200_stamps_checked_ts_404_marks_gone(db, make_item, monkeypatch):
    inset_into_db([make_item(1), make_item(2), make_item(3, "Movie")])
    age(db, "drama", [1, 2], 40)
    age(db, "movie", [3], 40)
    run_script(monkeypatch, FakeSession({url(1): 200, url(2): 404, url(3): 404}))
    assert db.one("SELECT checked_ts > now() - interval '1 minute' FROM drama WHERE id=1")
    assert db.q("SELECT ranking, released_at::text, rating FROM drama WHERE id=1") == [
        (100, "2026-10-01", 8.5)
    ]  # untouched data
    assert db.q("SELECT ranking, released_at::text, rating FROM drama WHERE id=2") == [(None, "9999-12-31", None)]
    assert db.one("SELECT ranking FROM movie WHERE id=3") is None


@pytest.mark.parametrize(
    "plan,gone", [(404, True), (410, True), (500, True), ([500, 200], False), ([500, 404], True), (503, False)]
)
def test_what_counts_as_gone(db, make_item, monkeypatch, plan, gone):
    """MDL answers a missing title with 500; one 500 followed by a good page is just a hiccup."""
    inset_into_db([make_item(1)])
    age(db, "drama", [1], 40)
    run_script(monkeypatch, FakeSession({url(1): plan}))
    assert (db.one("SELECT ranking FROM drama WHERE id=1") is None) is gone


def test_a_500_is_asked_twice_other_statuses_once(db, make_item, monkeypatch):
    inset_into_db([make_item(1), make_item(2)])
    age(db, "drama", [1, 2], 40)
    s = FakeSession({url(1): 500, url(2): 200})
    run_script(monkeypatch, s)
    assert [c[0] for c in s.calls].count(url(1)) == 2 and [c[0] for c in s.calls].count(url(2)) == 1


def test_fresh_rows_are_not_fetched(db, make_item, monkeypatch):
    inset_into_db([make_item(1), make_item(2)])
    age(db, "drama", [2], 40)
    s = FakeSession(default=200)
    run_script(monkeypatch, s)
    assert [c[0] for c in s.calls] == [url(2)]


def test_inconclusive_statuses_leave_the_row_stale(db, make_item, monkeypatch):
    inset_into_db([make_item(1), make_item(2), make_item(3)])
    age(db, "drama", [1, 2, 3], 40)
    run_script(monkeypatch, FakeSession({url(1): 502, url(2): 403, url(3): 200}))
    stale = db.q("SELECT id FROM drama WHERE checked_ts < now() - interval '30 days' ORDER BY id")
    assert stale == [(1,), (2,)]


def test_a_network_error_does_not_lose_the_rest_of_the_batch(db, make_item, monkeypatch, logs):
    inset_into_db([make_item(1), make_item(2), make_item(3)])
    age(db, "drama", [1, 2, 3], 40)
    run_script(monkeypatch, FakeSession({url(1): 200, url(2): TimeoutError("timed out"), url(3): 404}))
    assert db.one("SELECT checked_ts > now() - interval '1 minute' FROM drama WHERE id=1")
    assert db.one("SELECT ranking FROM drama WHERE id=3") is None
    assert (
        db.one("SELECT checked_ts < now() - interval '30 days' FROM drama WHERE id=2") and "request failed" in logs.text
    )


def test_stops_when_the_site_keeps_refusing(db, make_item, monkeypatch, logs):
    inset_into_db([make_item(i) for i in range(1, 9)] + [make_item(20, "Movie")])
    age(db, "drama", list(range(1, 9)), 40)
    age(db, "movie", [20], 40)
    s = FakeSession(default=403)
    run_script(monkeypatch, s)
    assert len(s.calls) == 5 and "site keeps refusing" in logs.text  # 5 in a row, then stop; movie table never reached
    assert db.one("SELECT checked_ts < now() - interval '30 days' FROM movie WHERE id=20")


def test_a_success_resets_the_refusal_streak(db, make_item, monkeypatch):
    inset_into_db([make_item(i) for i in range(1, 11)])
    db.q("UPDATE drama SET checked_ts = now() - make_interval(days => 60 - id)")  # id 1 is the oldest -> checked first
    plan = {url(i): 403 for i in range(1, 11)}
    plan[url(5)] = 200  # 4 refusals, a success, 4 more refusals, a success: never 5 in a row
    plan[url(10)] = 200
    s = FakeSession(plan)
    run_script(monkeypatch, s)
    assert [c[0] for c in s.calls] == [url(i) for i in range(1, 11)]


def test_batch_limit_and_oldest_first(db, make_item, monkeypatch):
    inset_into_db([make_item(i) for i in range(1, 251)])
    db.q("UPDATE drama SET checked_ts = now() - make_interval(days => 40 + id % 50)")
    s = FakeSession(default=200)
    run_script(monkeypatch, s)
    assert len(s.calls) == 200
    still_stale = db.q("SELECT id FROM drama WHERE checked_ts < now() - interval '30 days'")
    assert len(still_stale) == 50
    oldest_left = db.one("SELECT max(40 + id % 50) FROM drama WHERE checked_ts < now() - interval '30 days'")
    assert oldest_left <= 40 + 49


def test_null_checked_ts_falls_back_to_update_ts(db, make_item, monkeypatch):
    inset_into_db([make_item(1), make_item(2)])
    db.q("UPDATE drama SET checked_ts = NULL, update_ts = now() - interval '60 days' WHERE id = 1")
    db.q("UPDATE drama SET checked_ts = NULL, update_ts = now() WHERE id = 2")
    s = FakeSession(default=200)
    run_script(monkeypatch, s)
    assert [c[0] for c in s.calls] == [url(1)]


def test_nothing_stale_makes_no_requests(db, make_item, monkeypatch):
    inset_into_db([make_item(1)])
    s = FakeSession()
    run_script(monkeypatch, s)
    assert s.calls == []


def test_runs_on_the_first_release_schema(db, monkeypatch):
    """No checked_ts column yet: the script migrates it itself."""
    db.q("INSERT INTO drama (id, title, url, update_ts) VALUES (1, 'old', %s, now() - interval '90 days')", (url(1),))
    s = FakeSession({url(1): 404})
    run_script(monkeypatch, s)
    assert db.one("SELECT ranking FROM drama WHERE id=1") is None


def test_closes_session_and_connection(db, monkeypatch):
    s = FakeSession()
    run_script(monkeypatch, s)
    assert s.closed


def test_limit_flag_overrides_the_default_batch(db, make_item, monkeypatch):
    inset_into_db([make_item(i) for i in range(1, 31)])
    age(db, "drama", list(range(1, 31)), 40)
    s = FakeSession(default=200)
    run_script(monkeypatch, s, "--limit", "7")
    assert len(s.calls) == 7
    s = FakeSession(default=200)
    run_script(monkeypatch, s, "--limit", "1000")  # a catch-up run covers everything stale
    assert len(s.calls) == 23


def test_pause_flag_sets_the_delay_between_pages(db, make_item, monkeypatch):
    inset_into_db([make_item(i) for i in range(1, 4)])
    age(db, "drama", [1, 2, 3], 40)
    pauses = []
    monkeypatch.setattr(cffi, "Session", lambda **kw: FakeSession(default=200))
    monkeypatch.setattr(time, "sleep", pauses.append)
    monkeypatch.setattr("sys.argv", ["x", "--pause", "0.5"])
    runpy.run_path(SCRIPT, run_name="__main__")
    assert pauses == [0.5, 0.5, 0.5]


def test_environment_sets_the_defaults(db, make_item, monkeypatch):
    inset_into_db([make_item(i) for i in range(1, 11)])
    age(db, "drama", list(range(1, 11)), 40)
    monkeypatch.setenv("MDL_CHECK_BATCH", "4")
    s = FakeSession(default=200)
    run_script(monkeypatch, s)
    assert len(s.calls) == 4
