# pylint: disable=redefined-outer-name,unused-argument,protected-access,import-outside-toplevel,line-too-long,use-implicit-booleaness-not-comparison
# (pytest fixtures are injected by parameter name, tests poke at module internals, and the data tables are wide)
"""inset_into_db: routing, upsert rules, history, type changes, atomicity."""

import pytest

import mdl_psql
import mdl_schema
from mdl_psql import inset_into_db, table_for


def counts(db):
    return {t: db.one(f"SELECT count(*) FROM {t}") for t in ("tv", "drama", "movie")}


@pytest.mark.parametrize(
    "kind,table",
    [
        ("Drama", "drama"),
        ("Special", "drama"),
        ("Movie", "movie"),
        ("TV Show", "tv"),
        ("TV Program", "tv"),
        ("Something New", "tv"),
    ],
)
def test_table_for(kind, table):
    assert table_for(kind) == table


def test_inserts_into_the_right_tables(db, make_item):
    n = inset_into_db([make_item(1, "Drama"), make_item(2, "Movie"), make_item(3, "TV Show"), make_item(4, "Special")])
    assert n == 4 and counts(db) == {"tv": 1, "drama": 2, "movie": 1}
    row = db.q(
        "SELECT title, url, record_type, best_ranking, best_popularity, best_rating, synopsis FROM drama WHERE id=1"
    )[0]
    assert row[:3] == ("Show 1", "https://mydramalist.com/1-show-1", "Drama") and row[3:6] == (100, 200, 8.5)


def test_first_run_migrates_schema_and_backfills_checked_ts(db, make_item):
    db.q("INSERT INTO drama (id, title, update_ts) VALUES (900, 'old', '2024-01-01')")
    inset_into_db([make_item(1)])
    assert db.one("SELECT count(*) FROM information_schema.columns WHERE column_name='checked_ts'") == 3
    assert str(db.one("SELECT checked_ts FROM drama WHERE id=900")).startswith("2024-01-01")
    assert db.one("SELECT to_regclass('title_history')") == "title_history"
    inset_into_db([make_item(2)])  # second run: migration must be a no-op


def test_update_keeps_best_values(db, make_item):
    inset_into_db([make_item(1, ranking=50, popularity=60, rating=9.0)])
    inset_into_db([make_item(1, ranking=500, popularity=600, rating=7.0)])
    assert db.q("SELECT ranking, best_ranking, popularity, best_popularity, rating, best_rating FROM drama WHERE id=1")[
        0
    ] == (500, 50, 600, 60, 7.0, 9.0)
    inset_into_db([make_item(1, ranking=10, popularity=20, rating=9.5)])
    assert db.q("SELECT best_ranking, best_popularity, best_rating FROM drama WHERE id=1")[0] == (10, 20, 9.5)


@pytest.mark.parametrize("unranked", [None, 0, 999999, "n/a", ""])
def test_becoming_unranked_keeps_the_best_and_stores_null(db, make_item, unranked):
    inset_into_db([make_item(1, ranking=40, popularity=50, rating=8.0)])
    inset_into_db([make_item(1, ranking=unranked, popularity=unranked, rating=unranked)])
    assert db.q("SELECT ranking, best_ranking, popularity, best_popularity, rating, best_rating FROM drama WHERE id=1")[
        0
    ] == (None, 40, None, 50, None, 8.0)


def test_first_rank_after_unranked_becomes_the_best(db, make_item):
    inset_into_db([make_item(1, ranking=None, popularity=None, rating=None)])
    assert db.q("SELECT ranking, best_ranking, rating, best_rating FROM drama WHERE id=1")[0] == (
        None,
        None,
        None,
        None,
    )
    inset_into_db([make_item(1, ranking=700, popularity=80, rating=7.5)])
    assert db.q("SELECT ranking, best_ranking, popularity, best_popularity, rating, best_rating FROM drama WHERE id=1")[
        0
    ] == (700, 700, 80, 80, 7.5, 7.5)


def test_unranked_to_unranked_is_not_a_change(db, make_item):
    inset_into_db([make_item(1, ranking=None, popularity=None, rating=None)])
    first = db.one("SELECT update_ts FROM drama WHERE id=1")
    inset_into_db([make_item(1, ranking=None, popularity=None, rating=None)])
    assert db.one("SELECT update_ts FROM drama WHERE id=1") == first
    assert db.one("SELECT count(*) FROM title_history") == 0


def test_episodes_never_overwritten_by_null(db, make_item):
    inset_into_db([make_item(1)])
    db.q("UPDATE drama SET episodes = 16 WHERE id=1")
    inset_into_db([make_item(1, episodes=None)])
    assert db.one("SELECT episodes FROM drama WHERE id=1") == 16
    inset_into_db([make_item(1, episodes=20)])
    assert db.one("SELECT episodes FROM drama WHERE id=1") == 20


@pytest.mark.parametrize(
    "stored,replaced",
    [
        ("A full synopsis from the show page.", False),
        ("Cut off at the end...", True),
        ("No synopsis available", True),
        ("Remove ads", True),
    ],
)
def test_synopsis_only_replaced_when_missing_or_cut(db, make_item, stored, replaced):
    inset_into_db([make_item(1)])
    db.q("UPDATE drama SET synopsis=%s WHERE id=1", (stored,))
    inset_into_db([make_item(1, synopsis="Fresh calendar text...")])
    assert (db.one("SELECT synopsis FROM drama WHERE id=1") == "Fresh calendar text...") is replaced


def test_null_synopsis_is_filled(db, make_item):
    inset_into_db([make_item(1)])
    db.q("UPDATE drama SET synopsis=NULL WHERE id=1")
    inset_into_db([make_item(1, synopsis="Fresh")])
    assert db.one("SELECT synopsis FROM drama WHERE id=1") == "Fresh"


def test_update_ts_moves_only_on_real_change_checked_ts_always(db, make_item):
    inset_into_db([make_item(1)])
    db.q("UPDATE drama SET update_ts='2020-01-01', checked_ts='2020-01-01' WHERE id=1")
    inset_into_db([make_item(1)])  # identical data
    update_ts, checked_ts = db.q("SELECT update_ts, checked_ts FROM drama WHERE id=1")[0]
    assert str(update_ts).startswith("2020-01-01") and checked_ts.year >= 2026
    inset_into_db([make_item(1, ranking=7)])  # real change
    assert db.one("SELECT update_ts FROM drama WHERE id=1").year >= 2026


def test_history_rules(db, make_item):
    inset_into_db([make_item(1, ranking=10, popularity=20, rating=8.0)])
    inset_into_db([make_item(1, ranking=10, popularity=20, rating=8.0)])  # unchanged -> nothing
    assert db.one("SELECT count(*) FROM title_history") == 1
    inset_into_db([make_item(1, ranking=11, popularity=20, rating=8.0)])  # same day, changed -> row updated, not added
    assert db.q("SELECT ranking FROM title_history") == [(11,)]
    db.q("UPDATE title_history SET snapshot_date = snapshot_date - 1")  # pretend that was yesterday
    inset_into_db([make_item(1, ranking=11, popularity=20, rating=8.0)])  # same as last stored -> nothing
    assert db.one("SELECT count(*) FROM title_history") == 1
    inset_into_db([make_item(1, ranking=12, popularity=20, rating=8.0)])  # new day, changed -> new row
    assert db.one("SELECT count(*) FROM title_history") == 2


def test_history_stores_unranked_and_unrated_as_null_and_skips_all_null(db, make_item):
    inset_into_db(
        [
            make_item(1, ranking=None, popularity=None, rating=None),
            make_item(2, ranking=None, popularity=5, rating=None),
        ]
    )
    assert db.q("SELECT id, ranking, popularity, rating FROM title_history") == [(2, None, 5, None)]


@pytest.mark.parametrize(
    "old,new,expect",
    [
        ("TV Show", "Drama", "drama"),
        ("Drama", "Movie", "movie"),
        ("Movie", "TV Show", "tv"),
        ("Drama", "Special", "drama"),
        ("Special", "Drama", "drama"),
        ("Movie", "Drama", "drama"),
        ("TV Show", "Movie", "movie"),
    ],
)
def test_retyped_title_moves_without_leaving_a_duplicate(db, make_item, old, new, expect):
    inset_into_db([make_item(1, old, ranking=5)])
    db.q(f"UPDATE {table_for(old)} SET best_ranking=2, insert_ts='2024-05-05', episodes=12 WHERE id=1")
    inset_into_db([make_item(1, new, ranking=30)])
    assert sum(counts(db).values()) == 1 and db.one(f"SELECT count(*) FROM {expect} WHERE id=1") == 1
    row = db.q(f"SELECT record_type, best_ranking, ranking, episodes, insert_ts FROM {expect} WHERE id=1")[0]
    assert row[:4] == (new, 2, 30, 12) and str(row[4]).startswith("2024-05-05")


def test_move_ids_and_wrapper(db, make_item):
    inset_into_db([make_item(1, "TV Show"), make_item(2, "TV Show")])
    conn = mdl_psql.get_db_connection("MDL")
    with conn, conn.cursor() as cur:
        assert mdl_psql.move_ids(cur, [1, 2, 999], "drama") == 2  # unknown id ignored
        mdl_psql.move_if_reclassified(cur, 2, "drama")  # already there: no-op
    conn.close()
    assert counts(db) == {"tv": 0, "drama": 2, "movie": 0}


def test_duplicate_ids_in_one_batch_keep_the_last(db, make_item):
    assert inset_into_db([make_item(1, title="first"), make_item(1, title="second")]) == 1
    assert db.one("SELECT title FROM drama WHERE id=1") == "second"


def test_same_id_two_types_in_one_batch_ends_in_one_table(db, make_item):
    inset_into_db([make_item(1, "TV Show"), make_item(1, "Movie")])
    assert sum(counts(db).values()) == 1 and counts(db)["movie"] == 1


def test_bad_items_are_skipped_good_ones_stored(db, make_item, logs):
    bad = [{"title": "no id", "type": "Drama"}, {"id": 5, "title": "no type"}]
    assert inset_into_db(bad + [make_item(7)]) == 1
    assert counts(db)["drama"] == 1
    assert "ID Not Found" in logs.text and "Type Not Found" in logs.text


def test_defaults_and_validation(db, make_item):
    inset_into_db([{"id": 1, "type": "Drama", "released_at": "not-a-date", "rating": None}])
    row = db.q(
        "SELECT title, released_at, rating, ranking, popularity, genres, country, synopsis FROM drama WHERE id=1"
    )[0]
    assert row == (
        "No working Title",
        __import__("datetime").date(9999, 12, 31),
        None,
        None,
        None,
        "Default",
        "Country Name Not Found",
        "No synopsis available",
    )


def test_empty_input_touches_nothing(db):
    assert inset_into_db([]) == 0
    assert db.one("SELECT to_regclass('title_history')") is None  # no schema work for nothing


def test_unicode_quotes_and_sql_metacharacters_are_data(db, make_item):
    nasty = 'It\'s a "title"; DROP TABLE drama; -- 한국 ドラマ \u2019'
    inset_into_db([make_item(1, title=nasty, synopsis=nasty)])
    assert db.one("SELECT title FROM drama WHERE id=1") == nasty and db.one("SELECT count(*) FROM drama") == 1


def test_database_error_rolls_the_whole_batch_back(db, make_item, logs):
    db.q(
        """CREATE FUNCTION refuse_two() RETURNS trigger AS $$ BEGIN RAISE EXCEPTION 'no thanks'; END $$ LANGUAGE plpgsql;
            CREATE TRIGGER refuse BEFORE INSERT ON drama FOR EACH ROW WHEN (NEW.id = 2) EXECUTE FUNCTION refuse_two()"""
    )
    assert inset_into_db([make_item(1), make_item(2), make_item(3)]) == 0
    assert sum(counts(db).values()) == 0 and "ERROR" in logs.text


def test_large_batch_is_paged(db, make_item):
    items = [make_item(i, ["Drama", "Movie", "TV Show"][i % 3]) for i in range(1, 1501)]
    assert inset_into_db(items) == 1500 and sum(counts(db).values()) == 1500
    assert inset_into_db(items) == 1500 and sum(counts(db).values()) == 1500


def test_db_unreachable_returns_zero_without_raising(db, make_item, monkeypatch, logs):
    monkeypatch.setenv("PG_PORT", "1")
    monkeypatch.setenv("PG_CONNECT_TIMEOUT", "2")
    assert inset_into_db([make_item(1)]) == 0 and "ERROR" in logs.text


@pytest.mark.parametrize(
    "value,expected",
    [
        (5, 5),
        ("5", 5),
        (5.0, 5),
        (999998, 999998),
        (0, None),
        (-3, None),
        (999999, None),
        (2**40, None),
        (5.5, None),
        ("n/a", None),
        ("", None),
        (None, None),
        (True, None),
        (float("nan"), None),
        (float("inf"), None),
        ([1], None),
    ],
)
def test_clean_rank(value, expected):
    assert mdl_schema.clean_rank(value) == expected


@pytest.mark.parametrize(
    "value,expected",
    [
        (8.5, 8.5),
        ("8.5", 8.5),
        (10, 10.0),
        (7.126, 7.13),
        (0, None),
        (-1, None),
        (10.5, None),
        ("n/a", None),
        (None, None),
        (True, None),
        (float("nan"), None),
    ],
)
def test_clean_rating(value, expected):
    assert mdl_schema.clean_rating(value) == expected


@pytest.mark.parametrize(
    "value,expected", [(16, 16), ("16", 16), (0, 0), (None, None), (-1, None), (10000, None), (1.5, None), ("x", None)]
)
def test_clean_count(value, expected):
    assert mdl_schema.clean_count(value) == expected


def test_clean_id_and_text():
    assert mdl_schema.clean_id("123") == 123 and mdl_schema.clean_id(0) is None and mdl_schema.clean_id(2**31) is None
    assert mdl_schema.clean_id(None) is None and mdl_schema.clean_id("abc") is None
    assert mdl_schema.clean_text("a\x00b ", "d") == "ab" and mdl_schema.clean_text("  ", "d") == "d"
    assert mdl_schema.clean_text(None, "d") == "d" and mdl_schema.clean_text(12, "d") == "12"


def test_bad_values_never_fail_the_batch(db, make_item):
    """NUL characters, huge numbers, wrong types: cleaned or the one item skipped; the rest is stored."""
    bad = [
        make_item(1, title="nul\x00 inside", synopsis="\x00", ranking=2**40, popularity="x", rating=99, episodes=10**9),
        make_item(2, ranking=[1], genres=None, country=None, content_type="", type=5),
        make_item(2**40),
        make_item("abc"),
        make_item(None),
        make_item(7, type=None),
        make_item(8),
    ]
    assert inset_into_db(bad) == 3  # ids 1, 2 and 8; the other four are rejected with a warning
    assert db.q("SELECT title, synopsis, ranking, popularity, rating, episodes FROM drama WHERE id=1")[0] == (
        "nul inside",
        "No synopsis available",
        None,
        None,
        None,
        None,
    )
    assert db.q("SELECT genres, country, content_type, ranking, record_type FROM tv WHERE id=2")[0] == (
        "Default",
        "Country Name Not Found",
        "Content Type Not Found",
        None,
        "5",
    )
