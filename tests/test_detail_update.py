# pylint: disable=redefined-outer-name,unused-argument,protected-access,import-outside-toplevel,line-too-long,use-implicit-booleaness-not-comparison
# (pytest fixtures are injected by parameter name, tests poke at module internals, and the data tables are wide)
"""mdl_detail_update: page parsing and the dry-run / apply behaviour."""

import pytest

import mdl_detail_update as d
from helpers import FakeSession, Response, show_page
from mdl_psql import inset_into_db


def test_parse_full_page():
    r = d.parse_detail(show_page("Drama", 16, 'Line one &amp; two <span class="read-more-hidden"> hidden part</span>'))
    assert r == {"page_type": "Drama", "episodes": 16, "synopsis": "Line one & two hidden part"}


def test_parse_collapses_whitespace_and_keeps_paragraphs():
    r = d.parse_detail(show_page(synopsis="First   paragraph.\n\nSecond\tone."))
    assert r["synopsis"] == "First paragraph.\n\nSecond one."


def test_parse_movie_has_no_episodes_and_tv_program_type():
    assert d.parse_detail(show_page("Movie", None))["episodes"] is None
    assert d.parse_detail(show_page("TV Program", 5))["page_type"] == "TV Program"


def test_parse_missing_pieces_come_back_none():
    assert d.parse_detail("<html>nothing</html>") == {"page_type": None, "episodes": None, "synopsis": None}
    assert d.parse_detail(show_page(synopsis=None))["synopsis"] is None
    assert d.parse_detail(show_page(synopsis="x", edit_link=False))["synopsis"] is None  # unknown layout -> don't guess


def seed(db, make_item):
    inset_into_db([make_item(1, "TV Show"), make_item(2, "Drama"), make_item(3, "Movie")])


def run(monkeypatch, session, *args):
    monkeypatch.setattr(d.cffi_requests, "Session", lambda **kw: session)
    monkeypatch.setattr(d.time, "sleep", lambda s: None)
    monkeypatch.setattr("sys.argv", ["mdl_detail_update.py", "--pause", "0", *args])
    d.main()


def pages(**by_id):
    """pages(i1=html, i2=html): show pages for ids 1 and 2 as seeded by make_item."""
    return FakeSession(
        {f"https://mydramalist.com/{int(k[1:])}-show-{int(k[1:])}": Response(200, v) for k, v in by_id.items()}
    )


def test_dry_run_changes_nothing(db, make_item, monkeypatch, logs):
    seed(db, make_item)
    s = pages(
        i1=show_page("TV Program", 9, "Full tv"),
        i2=show_page("Drama", 16, "Full drama"),
        i3=show_page("Movie", None, "Full movie"),
    )
    run(monkeypatch, s)
    assert (
        db.one("SELECT count(episodes) FROM tv") == 0
        and db.one("SELECT synopsis FROM drama WHERE id=2") == "Cut off synopsis..."
    )
    assert "[DRY RUN] 3 rows need details" in logs.text and "[DRY RUN] fetched 3" in logs.text


def test_apply_fills_episodes_and_synopsis_movies_get_no_episode_count(db, make_item, monkeypatch):
    seed(db, make_item)
    run(
        monkeypatch,
        pages(
            i1=show_page("TV Program", 9, "Full tv"),
            i2=show_page("Drama", 16, "Full drama"),
            i3=show_page("Movie", 2, "Full movie"),
        ),
        "--apply",
    )
    assert db.q("SELECT episodes, synopsis FROM tv") == [(9, "Full tv")]
    assert db.q("SELECT episodes, synopsis FROM drama") == [(16, "Full drama")]
    assert db.q("SELECT episodes, synopsis FROM movie") == [(None, "Full movie")]


def test_rows_already_complete_are_not_fetched(db, make_item, monkeypatch):
    seed(db, make_item)
    db.q("UPDATE tv SET episodes=9, synopsis='Done' WHERE id=1")
    s = pages(i2=show_page(), i3=show_page("Movie", None))
    run(monkeypatch, s, "--apply")
    assert all("/1-show-1" not in url for url, _ in s.calls)


def test_retyped_title_is_moved_by_page_type(db, make_item, monkeypatch, logs):
    seed(db, make_item)  # id 1 is filed under tv
    run(
        monkeypatch,
        pages(i1=show_page("Drama", 12, "Now a drama"), i2=show_page(), i3=show_page("Movie", None)),
        "--apply",
    )
    assert db.one("SELECT count(*) FROM tv") == 0
    assert db.q("SELECT record_type, episodes, synopsis FROM drama WHERE id=1") == [("Drama", 12, "Now a drama")]
    assert "tv -> drama" in logs.text


@pytest.mark.parametrize(
    "page_type,table,record_type",
    [("Special", "drama", "Special"), ("Movie", "movie", "Movie"), ("TV Program", "tv", "TV Show")],
)
def test_each_page_type_lands_in_its_table(db, make_item, monkeypatch, page_type, table, record_type):
    inset_into_db([make_item(1, "Drama")])
    run(monkeypatch, pages(i1=show_page(page_type, 4, "Text")), "--apply")
    assert db.q(f"SELECT record_type FROM {table} WHERE id=1") == [(record_type,)]
    assert sum(db.one(f"SELECT count(*) FROM {t}") for t in ("tv", "drama", "movie")) == 1


def test_dry_run_reports_a_retype_but_does_not_move(db, make_item, monkeypatch, logs):
    inset_into_db([make_item(1, "TV Show")])
    run(monkeypatch, pages(i1=show_page("Drama", 3)))
    assert db.one("SELECT count(*) FROM tv") == 1 and "retyped 1" in logs.text


def test_failures_do_not_stop_the_run(db, make_item, monkeypatch, logs):
    seed(db, make_item)
    s = FakeSession(
        {
            "https://mydramalist.com/1-show-1": 404,
            "https://mydramalist.com/2-show-2": ConnectionError("reset"),
            "https://mydramalist.com/3-show-3": Response(200, show_page("Movie", None, "Full movie")),
        }
    )
    run(monkeypatch, s, "--apply")
    assert db.one("SELECT synopsis FROM movie WHERE id=3") == "Full movie"
    assert db.one("SELECT count(episodes) FROM tv") == 0 and "failed 2" in logs.text and "Status 404" in logs.text


def test_page_with_nothing_usable_leaves_the_row_alone(db, make_item, monkeypatch, logs):
    inset_into_db([make_item(1, "Drama")])
    run(monkeypatch, FakeSession(default=200, text="<html>cloudflare challenge</html>"), "--apply")
    assert (
        db.q("SELECT episodes, synopsis FROM drama") == [(None, "Cut off synopsis...")] and "nothing found" in logs.text
    )


def test_limit_stops_early(db, make_item, monkeypatch):
    seed(db, make_item)
    s = FakeSession(default=200, text=show_page())
    run(monkeypatch, s, "--limit", "2")
    assert len(s.calls) == 2


def test_unknown_episode_count_stays_null(db, make_item, monkeypatch):
    inset_into_db([make_item(1, "Drama")])
    run(monkeypatch, pages(i1=show_page("Drama", None, "Fresh")), "--apply")
    assert db.q("SELECT episodes, synopsis FROM drama") == [(None, "Fresh")]


def test_no_rows_is_a_clean_noop(db, monkeypatch, logs):
    run(monkeypatch, FakeSession(), "--apply")
    assert "0 rows need details" in logs.text
