# pylint: disable=redefined-outer-name,unused-argument,protected-access,import-outside-toplevel,line-too-long,use-implicit-booleaness-not-comparison
# (pytest fixtures are injected by parameter name, tests poke at module internals, and the data tables are wide)
"""The one-off that turns the old 'not ranked' / 'not rated' numbers into NULL."""

import sys

import pytest

import mdl_clean_placeholders as c
from mdl_psql import inset_into_db

OLD = {
    "ranking": 999999,
    "best_ranking": 99999,
    "popularity": 99999,
    "best_popularity": 999999,
    "rating": 0,
    "best_rating": 0,
}


def make_old(db, make_item, ids=(1,), table="drama"):
    inset_into_db([make_item(i) for i in ids])
    sets = ", ".join(f"{k} = {v}" for k, v in OLD.items())
    db.q(
        f"UPDATE {table} SET {sets}, update_ts = '2024-01-01', checked_ts = '2024-02-02' WHERE id = ANY(%s)",
        (list(ids),),
    )


def run_script(monkeypatch, *args):
    monkeypatch.setattr(sys, "argv", ["mdl_clean_placeholders.py", *args])
    c.main()


def test_dry_run_changes_nothing(db, make_item, monkeypatch, logs):
    make_old(db, make_item)
    run_script(monkeypatch)
    assert db.q("SELECT ranking, best_ranking, rating FROM drama WHERE id=1")[0] == (999999, 99999, 0)
    assert "rolled back (dry run" in logs.text and "drama.ranking: 1 rows changed" in logs.text


def test_apply_nulls_every_old_marker_in_all_tables_and_history(db, make_item, monkeypatch):
    make_old(db, make_item, ids=(1, 2))
    make_old(db, make_item, ids=(3,), table="drama")
    inset_into_db([make_item(4, "Movie"), make_item(5, "TV Show")])
    for table, i in (("movie", 4), ("tv", 5)):
        db.q(f"UPDATE {table} SET ranking = 999999, popularity = 99999, rating = 0, best_rating = 0 WHERE id = {i}")
    db.q("DELETE FROM title_history")
    db.q(
        "INSERT INTO title_history VALUES (1,'2025-05-19',99999,99999,NULL), (2,'2025-05-19',999999,10,7.5), (3,'2025-05-19',5,6,0)"
    )
    run_script(monkeypatch, "--apply")
    for table in ("drama", "tv", "movie"):
        assert (
            db.one(
                f"SELECT count(*) FROM {table} WHERE ranking IN (0,99999,999999) OR best_ranking IN (0,99999,999999) "
                "OR popularity IN (0,99999,999999) OR best_popularity IN (0,99999,999999) OR rating = 0 OR best_rating = 0"
            )
            == 0
        )
    assert (
        db.q("SELECT ranking, best_ranking, popularity, best_popularity, rating, best_rating FROM drama WHERE id=1")[0]
        == (None,) * 6
    )
    assert db.q("SELECT id, ranking, popularity, rating FROM title_history ORDER BY id") == [
        (1, None, None, None),
        (2, None, 10, 7.5),
        (3, 5, 6, None),
    ]


def test_real_values_and_timestamps_are_untouched(db, make_item, monkeypatch):
    inset_into_db([make_item(1, ranking=99998, popularity=5, rating=8.5)])
    db.q("UPDATE drama SET update_ts = '2024-01-01', checked_ts = '2024-02-02' WHERE id = 1")
    make_old(db, make_item, ids=(2,))
    run_script(monkeypatch, "--apply")
    assert db.q(
        "SELECT ranking, popularity, rating, best_ranking, update_ts::text, checked_ts::text FROM drama WHERE id=1"
    )[0] == (99998, 5, 8.5, 99998, "2024-01-01 00:00:00", "2024-02-02 00:00:00")
    assert db.q("SELECT update_ts::text, checked_ts::text FROM drama WHERE id=2")[0] == (
        "2024-01-01 00:00:00",
        "2024-02-02 00:00:00",
    )


def test_second_run_changes_nothing(db, make_item, monkeypatch, logs):
    make_old(db, make_item)
    run_script(monkeypatch, "--apply")
    before = logs.text
    run_script(monkeypatch, "--apply")
    assert "0 values in total" in logs.text[len(before) :]


@pytest.mark.parametrize("bad", [-1, 0])
def test_non_positive_ranks_are_nulled_too(db, make_item, monkeypatch, bad):
    inset_into_db([make_item(1)])
    db.q("UPDATE drama SET ranking = %s, best_ranking = %s WHERE id = 1", (bad, bad))
    run_script(monkeypatch, "--apply")
    assert db.q("SELECT ranking, best_ranking FROM drama WHERE id=1")[0] == (None, None)


def test_old_unknown_release_date_becomes_9999(db, make_item, monkeypatch):
    inset_into_db([make_item(1), make_item(2)])
    db.q("UPDATE drama SET released_at = '2099-12-31', update_ts = '2024-01-01' WHERE id = 1")
    db.q("UPDATE drama SET released_at = '2027-05-01' WHERE id = 2")
    run_script(monkeypatch, "--apply")
    assert db.q("SELECT id, released_at::text, update_ts::text FROM drama ORDER BY id") == [
        (1, "9999-12-31", "2024-01-01 00:00:00"),
        (2, "2027-05-01", db.q("SELECT update_ts::text FROM drama WHERE id=2")[0][0]),
    ]
