# pylint: disable=redefined-outer-name,unused-argument,protected-access,import-outside-toplevel,line-too-long,use-implicit-booleaness-not-comparison
# (pytest fixtures are injected by parameter name, tests poke at module internals, and the data tables are wide)
"""mdl_psql_history: which quarters run, in what order, and how failures are contained."""

from datetime import datetime

import pytest

import mdl_psql_history as h
from conftest import item


@pytest.fixture
def now(monkeypatch):
    monkeypatch.setattr(h, "now", datetime(2026, 2, 10))


def test_default_is_the_last_three_quarters_oldest_first(now):
    assert h.quarters(False) == [(2025, 3), (2025, 4), (2026, 1)]


def test_full_walks_every_quarter_since_2016(now):
    q = h.quarters(True)
    assert q[0] == (2016, 1) and q[-1] == (2026, 1) and len(q) == 41 and q == sorted(q)


@pytest.mark.parametrize("month,expected", [(1, (2026, 1)), (3, (2026, 1)), (4, (2026, 2)), (12, (2026, 4))])
def test_current_quarter_boundaries(monkeypatch, month, expected):
    monkeypatch.setattr(h, "now", datetime(2026, month, 15))
    assert h.quarters(False)[-1] == expected


def run(monkeypatch, get, argv=()):
    stored, sleeps = [], []
    monkeypatch.setattr(h, "get_seasonal_data", get)
    monkeypatch.setattr(h, "inset_into_db", lambda items: stored.append(len(items)) or len(items))
    monkeypatch.setattr(h.time, "sleep", sleeps.append)
    monkeypatch.setattr(h.cffi_requests, "Session", lambda **kw: type("S", (), {"close": lambda self: None})())
    monkeypatch.setattr("sys.argv", ["mdl_psql_history.py", *argv])
    h.main()
    return stored, sleeps


def test_each_quarter_is_stored_as_fetched_with_pauses_between(now, monkeypatch, logs):
    seen = []

    def get(y, q, scraper=None):
        seen.append((y, q))
        return [item(y * 10 + q)] * 2

    stored, sleeps = run(monkeypatch, get)
    assert seen == [(2025, 3), (2025, 4), (2026, 1)] and stored == [2, 2, 2]
    assert sleeps == [h.PAUSE_SECONDS] * 2  # between quarters, not after the last
    assert "6 records stored over 3 quarters" in logs.text


def test_an_empty_quarter_is_not_stored_and_the_rest_continue(now, monkeypatch, logs):
    stored, _ = run(monkeypatch, lambda y, q, scraper=None: [] if (y, q) == (2025, 4) else [item(1)])
    assert stored == [1, 1] and "0 shows, 0 stored" in logs.text


def test_full_flag_runs_all_quarters(now, monkeypatch):
    stored, sleeps = run(monkeypatch, lambda y, q, scraper=None: [item(1)], ["--full"])
    assert len(stored) == 41 and len(sleeps) == 40


def test_session_is_closed_even_if_a_fetch_raises(now, monkeypatch):
    closed = []
    monkeypatch.setattr(
        h.cffi_requests, "Session", lambda **kw: type("S", (), {"close": lambda self: closed.append(1)})()
    )
    monkeypatch.setattr(h, "get_seasonal_data", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("boom")))
    monkeypatch.setattr("sys.argv", ["x"])
    with pytest.raises(RuntimeError):
        h.main()
    assert closed == [1]
