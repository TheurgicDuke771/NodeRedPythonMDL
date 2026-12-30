# pylint: disable=redefined-outer-name,unused-argument,protected-access,import-outside-toplevel,line-too-long,use-implicit-booleaness-not-comparison
# (pytest fixtures are injected by parameter name, tests poke at module internals, and the data tables are wide)
"""Calendar parsing, fetching, caching and failure fallbacks (no network)."""

import json
import os

import pytest

import mdl_seasonal_data as m
from helpers import FakeSession, Response

FIXTURE = os.path.join(os.path.dirname(__file__), "fixtures", "calendar_sample.html")


@pytest.fixture(autouse=True)
def isolated(tmp_path, monkeypatch):
    monkeypatch.setattr(m, "CACHE_DIR", str(tmp_path / "cache"))
    monkeypatch.setattr(m.time, "sleep", lambda s: None)


@pytest.fixture
def html():
    with open(FIXTURE, encoding="utf8") as f:
        return f.read()


def test_parse_real_calendar_fragment(html):
    items = m.parse_calendar(html)
    assert [i["type"] for i in items] == ["Drama", "Drama", "Movie", "Movie", "TV Show", "TV Show"]
    for i in items:
        assert isinstance(i["id"], int) and i["url"].startswith("/") and str(i["id"]) in i["url"]
        assert i["title"] and i["country"] and i["genres"] and i["cover"].startswith("https://")
        assert i["thumbnail"] == i["cover"].replace("_4c.", "_4t.")
        assert i["episodes"] is None  # not on the calendar page
        assert i["ranking"] is None or isinstance(i["ranking"], int)  # None = not ranked
        assert i["popularity"] is None or isinstance(i["popularity"], int)
        assert i["rating"] is None or isinstance(i["rating"], float)  # None = not rated
        assert len(i["released_at"]) == 10


def test_nationality_mapped_to_country(html):
    for i in m.parse_calendar(html):
        nationality = next(
            (i["content_type"][: -len(x) - 1] for x in m.TYPE_SUFFIXES if i["content_type"].endswith(" " + x)),
            i["content_type"],
        )
        assert i["country"] == m.NATIONALITY_TO_COUNTRY.get(nationality, nationality)


def test_empty_and_garbage_pages_parse_to_nothing():
    assert m.parse_calendar("") == [] and m.parse_calendar("<html>blocked</html>") == []


def test_cards_without_an_id_are_dropped(html):
    broken = html.replace('data-id="', 'data-x="').replace('href="/', 'href="nothing/')
    assert all(i["id"] for i in m.parse_calendar(broken))


def test_fetch_ok(html):
    s = FakeSession(default=200, text=html)
    assert len(m._fetch_calendar(s, 2026, 4)) == 6
    url, kw = s.calls[0]
    assert (
        url.endswith("/episode-calendar/q4-2026")
        and kw["params"]["fragment"] == "1"
        and kw["headers"]["X-Requested-With"] == "XMLHttpRequest"
    )


def test_fetch_retries_a_403_then_succeeds(html, logs):
    page = "https://mydramalist.com/episode-calendar/q4-2026"
    s = FakeSession({page: [Response(403, "no", page), Response(200, html, page)]})
    assert len(m._fetch_calendar(s, 2026, 4)) == 6 and len(s.calls) == 2 and "WARNING: Status 403" in logs.text


def test_fetch_gives_up_after_the_retries(html):
    s = FakeSession(default=403)
    with pytest.raises(Exception, match="Status: 403"):
        m._fetch_calendar(s, 2026, 4)
    assert len(s.calls) == len(m.RETRY_DELAYS) + 1


def test_fetch_raises_when_layout_changed_and_page_is_empty():
    with pytest.raises(Exception, match="No shows found"):
        m._fetch_calendar(FakeSession(default=200, text="<html>new layout</html>"), 2026, 4)


def test_get_seasonal_data_caches(html):
    s = FakeSession(default=200, text=html)
    assert len(m.get_seasonal_data(2026, 4, scraper=s)) == 6
    assert len(m.get_seasonal_data(2026, 4, scraper=s)) == 6
    assert len(s.calls) == 1  # second call served from cache
    assert not [f for f in os.listdir(m.CACHE_DIR) if f.endswith(".tmp")]


def test_expired_cache_refetches(html):
    s = FakeSession(default=200, text=html)
    m.get_seasonal_data(2026, 4, scraper=s)
    cache = os.path.join(m.CACHE_DIR, "q4-2026.json")
    old = os.path.getmtime(cache) - m.CACHE_MAX_AGE - 5
    os.utime(cache, (old, old))
    m.get_seasonal_data(2026, 4, scraper=s)
    assert len(s.calls) == 2


def test_failure_falls_back_to_recent_cache(html, logs):
    m.get_seasonal_data(2026, 4, scraper=FakeSession(default=200, text=html))
    cache = os.path.join(m.CACHE_DIR, "q4-2026.json")
    old = os.path.getmtime(cache) - 3 * 3600
    os.utime(cache, (old, old))
    assert len(m.get_seasonal_data(2026, 4, scraper=FakeSession(default=403))) == 6
    assert "ERROR" in logs.text and "Using cached data" in logs.text


def test_failure_with_no_or_ancient_cache_returns_empty(html):
    assert m.get_seasonal_data(2026, 4, scraper=FakeSession(default=403)) == []
    os.remove(os.path.join(m.CACHE_DIR, "q4-2026.json.failed"))
    with open(os.path.join(m.CACHE_DIR, "q4-2026.json"), "w", encoding="utf-8") as f:
        json.dump([{"id": 1}], f)
    old = os.path.getmtime(os.path.join(m.CACHE_DIR, "q4-2026.json")) - m.STALE_MAX_AGE - 60
    os.utime(os.path.join(m.CACHE_DIR, "q4-2026.json"), (old, old))
    assert m.get_seasonal_data(2026, 4, scraper=FakeSession(default=403)) == []


def test_failed_fetch_backs_off_instead_of_hammering(html):
    bad = FakeSession(default=403)
    m.get_seasonal_data(2026, 4, scraper=bad)
    calls = len(bad.calls)
    m.get_seasonal_data(2026, 4, scraper=bad)
    assert len(bad.calls) == calls  # second call skipped by the .failed marker
    os.remove(os.path.join(m.CACHE_DIR, "q4-2026.json.failed"))
    assert len(m.get_seasonal_data(2026, 4, scraper=FakeSession(default=200, text=html))) == 6


def test_network_exception_is_contained(html):
    class Boom(FakeSession):
        def get(self, url, **kw):
            raise ConnectionError("connection reset")

    assert m.get_seasonal_data(2026, 3, scraper=Boom()) == []


def test_quarters_are_cached_separately(html):
    s = FakeSession(default=200, text=html)
    m.get_seasonal_data(2026, 3, scraper=s)
    m.get_seasonal_data(2026, 4, scraper=s)
    assert len(s.calls) == 2


def test_caller_supplied_scraper_is_not_closed(html):
    s = FakeSession(default=200, text=html)
    m.get_seasonal_data(2026, 4, scraper=s)
    assert not s.closed


def test_add_episode_counts_survives_unreachable_db(monkeypatch):
    import db_connection

    def boom(_name):
        raise RuntimeError("db down")

    monkeypatch.setattr(db_connection, "get_db_connection", boom)
    assert m.add_episode_counts([{"id": 1, "episodes": None}]) == [{"id": 1, "episodes": None}]
