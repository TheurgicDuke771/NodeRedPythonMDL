# pylint: disable=redefined-outer-name,unused-argument,protected-access,import-outside-toplevel,line-too-long,use-implicit-booleaness-not-comparison
# (pytest fixtures are injected by parameter name, tests poke at module internals, and the data tables are wide)
"""emby_report_cron: incremental load, idempotency and error handling, with a fake Emby."""

import os
import runpy

import pytest
import requests

from helpers import Response

SCRIPT = os.path.join(os.path.dirname(__file__), "..", "python_scripts", "emby_report_cron.py")
URL = "http://emby.test:8096"


def row(when, item=1, device="Mac", user="u"):
    return [when, user, item, "Episode", f"Show {item}", "DirectPlay", "Web", device, 100, 5, "10.0.0.1"]


class FakeEmby:
    def __init__(self, rows, auth=200, query=200, fail=None):
        self.rows, self.auth, self.query, self.fail, self.queries = rows, auth, query, fail, []

    def post(self, url, params=None, headers=None, data=None, timeout=None, **kw):
        if self.fail:
            raise self.fail
        assert timeout, "every request needs a timeout"
        if url.endswith("/Users/AuthenticateByName"):
            return Response(self.auth, payload={"AccessToken": "TOK3N"}, url=url)
        self.queries.append(params["CustomQueryString"])
        assert params["X-Emby-Token"] == "TOK3N" and params["ReplaceUserId"] == "True"
        sql = params["CustomQueryString"]
        rows = self.rows
        if " WHERE DateCreated > '" in sql:
            since = sql.split("'")[1]
            rows = [r for r in rows if r[0] > since]
        return Response(self.query, payload={"colums": [], "results": rows, "message": ""}, url=url)


@pytest.fixture
def emby(db, monkeypatch):
    monkeypatch.setenv("EMBY_IP", URL)
    monkeypatch.setenv("EMBY_USER_NAME", "me")
    monkeypatch.setenv("EMBY_PASSWORD", "sup3rsecretpw")
    monkeypatch.setenv("EMBY_USER_ID", "abc")
    monkeypatch.setattr("sys.argv", ["emby_report_cron.py"])

    def go(fake, *args):
        monkeypatch.setattr(requests, "post", fake.post)
        monkeypatch.setattr("sys.argv", ["emby_report_cron.py", *args])
        runpy.run_path(SCRIPT, run_name="__main__")

    return go


def stored(db):
    return db.one("SELECT count(*) FROM playbackactivity", database="emby_test")


def test_first_run_pulls_everything(db, emby, logs):
    fake = FakeEmby([row("2026-12-01 10:00:00.1234567"), row("2026-12-02 10:00:00", 2)])
    emby(fake)
    assert stored(db) == 2 and "WHERE" not in fake.queries[0] and "full history" in logs.text
    assert "2 records received, 2 new records inserted" in logs.text


def test_later_runs_ask_only_for_new_rows_with_a_day_of_overlap(db, emby):
    rows = [row("2026-12-01 10:00:00"), row("2026-12-05 10:00:00", 2)]
    emby(FakeEmby(rows))
    fake = FakeEmby(rows + [row("2026-12-06 10:00:00", 3)])
    emby(fake)
    assert "WHERE DateCreated > '2026-12-04 10:00:00'" in fake.queries[0]
    assert stored(db) == 3


def test_overlap_rows_and_repeat_runs_never_duplicate(db, emby, logs):
    rows = [row("2026-12-01 10:00:00"), row("2026-12-02 10:00:00", 2)]
    for _ in range(3):
        emby(FakeEmby(rows))
    assert stored(db) == 2 and "0 new records inserted" in logs.text


def test_history_survives_when_emby_forgets(db, emby):
    emby(FakeEmby([row("2026-12-01 10:00:00"), row("2026-12-02 10:00:00", 2)]))
    emby(FakeEmby([row("2026-12-09 10:00:00", 3)]))  # the plugin was reset: old rows are gone from Emby
    assert stored(db) == 3


def test_full_flag_repulls_without_duplicates(db, emby):
    rows = [row("2026-12-01 10:00:00"), row("2026-12-02 10:00:00", 2)]
    emby(FakeEmby(rows))
    fake = FakeEmby(rows)
    emby(fake, "--full")
    assert "WHERE" not in fake.queries[0] and stored(db) == 2


def test_same_moment_on_two_devices_are_two_plays(db, emby):
    emby(FakeEmby([row("2026-12-01 10:00:00", 1, "Mac"), row("2026-12-01 10:00:00", 1, "TV")]))
    assert stored(db) == 2


def test_no_rows_is_fine(db, emby, logs):
    emby(FakeEmby([]))
    assert stored(db) == 0 and "No new records" in logs.text


def test_malformed_record_inserts_nothing(db, emby, logs):
    emby(FakeEmby([row("2026-12-01 10:00:00"), ["2026-12-02 10:00:00", "u"]]))
    assert stored(db) == 0 and "Data missing in record" in logs.text


@pytest.mark.parametrize("kwargs", [{"auth": 401}, {"query": 500}])
def test_http_errors_are_logged_and_change_nothing(db, emby, logs, kwargs):
    emby(FakeEmby([row("2026-12-01 10:00:00")], **kwargs))
    assert stored(db) == 0 and "ERROR" in logs.text and "HTTP" in logs.text


def test_emby_unreachable_is_logged_not_raised(db, emby, logs):
    emby(FakeEmby([], fail=requests.ConnectionError(f"failed: {URL}/emby/x?X-Emby-Token=TOK3N&a=1 pw=sup3rsecretpw")))
    assert "ERROR" in logs.text and "TOK3N" not in logs.text and "sup3rsecretpw" not in logs.text


def test_a_failed_run_keeps_existing_data(db, emby):
    emby(FakeEmby([row("2026-12-01 10:00:00")]))
    emby(FakeEmby([], fail=requests.ConnectionError("down")))
    assert stored(db) == 1


def test_database_down_is_logged_not_raised(db, emby, monkeypatch, logs):
    monkeypatch.setenv("PG_PORT", "1")
    monkeypatch.setenv("PG_CONNECT_TIMEOUT", "2")
    emby(FakeEmby([row("2026-12-01 10:00:00")]))
    assert "ERROR" in logs.text


def test_creates_the_unique_key_on_an_old_table(db, emby):
    emby(FakeEmby([row("2026-12-01 10:00:00")]))
    assert db.one("SELECT count(*) FROM pg_indexes WHERE indexname='playbackactivity_uq'", database="emby_test") == 1
