# pylint: disable=redefined-outer-name,unused-argument,protected-access,import-outside-toplevel,line-too-long,use-implicit-booleaness-not-comparison
# (pytest fixtures are injected by parameter name, tests poke at module internals, and the data tables are wide)
"""mdl_dump_backfill against a small hand-made pg_dumpall file."""

import pytest

import mdl_dump_backfill as b
from mdl_psql import inset_into_db

MDL_COLS = "id, title, episodes, ranking, best_ranking, popularity, best_popularity, country, content_type, record_type, synopsis, released_at, url, genres, thumbnail, cover, rating, best_rating, insert_ts, update_ts"
BKP_COLS = MDL_COLS.replace("record_type", "type")
EMBY_COLS = "datecreated, username, itemid, itemtype, itemname, playbackmethod, clientname, devicename, playduration, pauseduration, remoteaddress"


def mdl_row(
    row_id,
    title="T",
    eps="16",
    rank="50",
    best_rank="40",
    pop="60",
    best_pop="55",
    rtype="Drama",
    syn="Full synopsis.",
    rating="8.5",
    best_rating="9",
    ins="2023-01-01 00:00:00",
    upd="2025-05-01 06:00:00",
):
    return "\t".join(
        [
            str(row_id),
            title,
            eps,
            rank,
            best_rank,
            pop,
            best_pop,
            "South Korea",
            f"Korean {rtype}",
            rtype,
            syn,
            "2023-02-02",
            f"https://mydramalist.com/{row_id}-t",
            "Drama",
            "t",
            "c",
            rating,
            best_rating,
            ins,
            upd,
        ]
    )


def block(table, cols, rows):
    return f"COPY public.{table} ({cols}) FROM stdin;\n" + "".join(r + "\n" for r in rows) + "\\.\n\n"


def dump(tmp_path, tv=(), drama=(), movie=(), bkp=(), emby=(), emby_bkp=()):
    text = "-- PostgreSQL database cluster dump\n\nSET client_encoding = 'UTF8';\n\n"
    text += block("tv", MDL_COLS, tv) + block("drama", MDL_COLS, drama) + block("movie", MDL_COLS, movie)
    text += block("tv_bkp", BKP_COLS, bkp) + block("drama_bkp", BKP_COLS, []) + block("movie_bkp", BKP_COLS, [])
    text += block("playbackactivity", EMBY_COLS, emby) + block("playbackactivity_bkp_20221113", EMBY_COLS, emby_bkp)
    text += block("dairy", "id, name", ["1\tmilk"])
    path = tmp_path / "dump.sql"
    path.write_text(text, encoding="utf8")
    return str(path)


def counts(db):
    return {t: db.one(f"SELECT count(*) FROM {t}") for t in ("tv", "drama", "movie")}


def test_read_copy_blocks_only_wanted_tables_and_nulls_survive(tmp_path):
    path = dump(tmp_path, drama=[mdl_row(1, eps="\\N")])
    blocks = b.read_copy_blocks(path, {"drama"})
    assert list(blocks) == ["drama"] and blocks["drama"][0][0] == "id" and "\\N" in blocks["drama"][1]


def test_dry_run_rolls_everything_back(db, tmp_path):
    path = dump(tmp_path, drama=[mdl_row(1)], movie=[mdl_row(2, rtype="Movie")])
    b.backfill_mdl(path, apply=False)
    assert counts(db) == {"tv": 0, "drama": 0, "movie": 0} and db.one("SELECT to_regclass('title_history')") is None


def test_apply_inserts_into_the_table_for_the_type(db, tmp_path):
    path = dump(
        tmp_path,
        tv=[mdl_row(1, rtype="TV Show")],
        drama=[mdl_row(2), mdl_row(3, rtype="Special")],
        movie=[mdl_row(4, rtype="Movie")],
    )
    b.backfill_mdl(path, apply=True)
    assert counts(db) == {"tv": 1, "drama": 2, "movie": 1}
    row = db.q(
        "SELECT episodes, ranking, best_ranking, url, insert_ts::text, update_ts::text, checked_ts::text FROM drama WHERE id=2"
    )[0]
    assert row == (
        16,
        50,
        40,
        "https://mydramalist.com/2-t",
        "2023-01-01 00:00:00",
        "2025-05-01 06:00:00",
        "2025-05-01 06:00:00",
    )


def test_second_apply_adds_nothing(db, tmp_path):
    path = dump(
        tmp_path,
        drama=[mdl_row(1), mdl_row(2)],
        movie=[mdl_row(3, rtype="Movie")],
        bkp=[mdl_row(1, upd="2023-06-01 00:00:00")],
    )
    b.backfill_mdl(path, apply=True)
    before = (counts(db), db.one("SELECT count(*) FROM title_history"))
    b.backfill_mdl(path, apply=True)
    assert (counts(db), db.one("SELECT count(*) FROM title_history")) == before


def test_title_filed_under_two_types_keeps_the_newest(db, tmp_path):
    path = dump(
        tmp_path,
        tv=[mdl_row(1, title="old as tv", rtype="TV Show", upd="2024-01-01 00:00:00")],
        drama=[mdl_row(1, title="new as drama", rtype="Drama", upd="2025-03-01 00:00:00")],
    )
    b.backfill_mdl(path, apply=True)
    assert (
        counts(db) == {"tv": 0, "drama": 1, "movie": 0}
        and db.one("SELECT title FROM drama WHERE id=1") == "new as drama"
    )


def test_type_decides_the_table_not_where_the_row_was_filed(db, tmp_path):
    b.backfill_mdl(dump(tmp_path, tv=[mdl_row(1, rtype="Movie")]), apply=True)
    assert counts(db) == {"tv": 0, "drama": 0, "movie": 1}


def test_live_title_keeps_live_values_and_gains_what_the_dump_knows(db, make_item, tmp_path):
    inset_into_db([make_item(1, ranking=300, popularity=400, rating=7.0, title="Live title")])
    db.q("UPDATE drama SET insert_ts='2026-12-01'")
    path = dump(
        tmp_path,
        drama=[
            mdl_row(
                1,
                title="Dump title",
                eps="12",
                best_rank="5",
                best_pop="9",
                best_rating="9.9",
                syn="Full dump synopsis",
                ins="2022-01-01 00:00:00",
            )
        ],
    )
    b.backfill_mdl(path, apply=True)
    row = db.q(
        "SELECT title, ranking, rating, episodes, best_ranking, best_popularity, best_rating::float, synopsis, insert_ts::text FROM drama WHERE id=1"
    )[0]
    assert row == ("Live title", 300, 7.0, 12, 5, 9, 9.9, "Full dump synopsis", "2022-01-01 00:00:00")


def test_live_values_that_are_better_or_complete_are_not_downgraded(db, make_item, tmp_path):
    inset_into_db([make_item(1, ranking=2, popularity=3, rating=9.9)])
    db.q("UPDATE drama SET episodes=20, synopsis='Live full synopsis'")
    b.backfill_mdl(dump(tmp_path, drama=[mdl_row(1, eps="12", best_rank="40", syn="Dump synopsis")]), apply=True)
    assert db.q("SELECT episodes, best_ranking, synopsis FROM drama")[0] == (20, 2, "Live full synopsis")


def test_live_title_in_another_table_is_not_duplicated(db, make_item, tmp_path):
    inset_into_db([make_item(1, "Movie")])
    b.backfill_mdl(dump(tmp_path, drama=[mdl_row(1)]), apply=True)  # dump says drama, live says movie: live is newer
    assert counts(db) == {"tv": 0, "drama": 0, "movie": 1}


def test_history_snapshots_from_main_and_bkp_without_repeats(db, tmp_path):
    path = dump(
        tmp_path,
        drama=[mdl_row(1, rank="50", upd="2025-05-01 00:00:00")],
        bkp=[
            mdl_row(1, rank="70", upd="2023-01-01 00:00:00"),
            mdl_row(1, rank="70", upd="2023-03-01 00:00:00"),  # same values again -> skipped
            mdl_row(1, rank="60", upd="2024-01-01 00:00:00"),
        ],
    )
    b.backfill_mdl(path, apply=True)
    assert db.q("SELECT snapshot_date::text, ranking FROM title_history WHERE id=1 ORDER BY 1") == [
        ("2023-01-01", 70),
        ("2024-01-01", 60),
        ("2025-05-01", 50),
    ]


def test_placeholders_and_empty_snapshots_are_not_history(db, tmp_path):
    b.backfill_mdl(dump(tmp_path, drama=[mdl_row(1, rank="999999", pop="999999", rating="0")]), apply=True)
    assert db.one("SELECT count(*) FROM title_history") == 0 and counts(db)["drama"] == 1


@pytest.mark.parametrize("marker", ["99999", "999999"])
def test_the_dumps_not_ranked_markers_are_stored_as_null_everywhere(db, tmp_path, marker):
    """Both markers the old data used, in the live table, its best_* columns and the history."""
    path = dump(
        tmp_path,
        drama=[
            mdl_row(
                1,
                rank=marker,
                pop=marker,
                best_rank=marker,
                best_pop=marker,
                rating="0",
                best_rating="0",
                upd="2025-05-01 00:00:00",
            )
        ],
        bkp=[mdl_row(1, rank="70", pop="90", upd="2023-01-01 00:00:00")],
    )
    b.backfill_mdl(path, apply=True)
    assert db.q("SELECT ranking, best_ranking, popularity, best_popularity, rating, best_rating FROM drama WHERE id=1")[
        0
    ] == (None, None, None, None, None, None)
    # the all-NULL 2025 snapshot carries no information and is skipped; the real 2023 one stays
    assert db.q("SELECT snapshot_date::text, ranking, popularity FROM title_history WHERE id=1 ORDER BY 1") == [
        ("2023-01-01", 70, 90)
    ]


def test_a_real_rank_next_to_the_markers_is_kept(db, tmp_path):
    b.backfill_mdl(
        dump(tmp_path, drama=[mdl_row(1, rank="99998", pop="1", best_rank="12", best_pop="1", rating="7.5")]),
        apply=True,
    )
    assert db.q("SELECT ranking, best_ranking, popularity, rating FROM drama WHERE id=1")[0] == (99998, 12, 1, 7.5)


def test_null_episodes_and_odd_text_load(db, tmp_path):
    b.backfill_mdl(
        dump(tmp_path, drama=[mdl_row(1, eps="\\N", title="Quote\\' and \\\\ backslash", syn="Tab\\tinside")]),
        apply=True,
    )
    assert db.q("SELECT episodes, title FROM drama")[0][0] is None


def test_missing_table_in_dump_is_an_error_and_changes_nothing(db, tmp_path):
    path = tmp_path / "bad.sql"
    path.write_text(block("tv", MDL_COLS, [mdl_row(1)]), encoding="utf8")
    with pytest.raises(Exception, match="no data for"):
        b.backfill_mdl(str(path), apply=True)
    assert counts(db) == {"tv": 0, "drama": 0, "movie": 0}


def test_bad_value_aborts_the_transaction(db, tmp_path):
    with pytest.raises(Exception):
        b.backfill_mdl(dump(tmp_path, drama=[mdl_row(1), mdl_row(2, rank="abc")]), apply=True)
    assert counts(db)["drama"] == 0


def emby_row(when, user="u", item="1", device="Mac", name="Show"):
    return "\t".join([when, user, item, "Episode", name, "DirectPlay", "Web", device, "100", "5", "10.0.0.1"])


def emby_count(db):
    return db.one("SELECT count(*) FROM playbackactivity", database="emby_test")


def test_emby_dry_run_then_apply_then_repeat(db, tmp_path):
    path = dump(
        tmp_path,
        emby=[emby_row("2023-01-01 10:00:00.123456"), emby_row("2023-01-02 10:00:00")],
        emby_bkp=[emby_row("2022-01-01 10:00:00")],
    )
    b.backfill_emby(path, apply=False)
    assert emby_count(db) == 0
    b.backfill_emby(path, apply=True)
    assert emby_count(db) == 3
    b.backfill_emby(path, apply=True)
    assert emby_count(db) == 3
    assert "playbackactivity_uq" in [
        r[0] for r in db.q("SELECT indexname FROM pg_indexes WHERE tablename='playbackactivity'", database="emby_test")
    ]


def test_emby_duplicates_between_dump_and_live_and_inside_dump(db, tmp_path):
    db.q(
        "INSERT INTO playbackactivity (datecreated, username, itemid, devicename) VALUES ('2023-01-01 10:00:00', 'u', 1, 'Mac')",
        database="emby_test",
    )
    path = dump(
        tmp_path,
        emby=[emby_row("2023-01-01 10:00:00"), emby_row("2023-01-03 10:00:00")],
        emby_bkp=[emby_row("2023-01-03 10:00:00")],
    )
    b.backfill_emby(path, apply=True)
    assert emby_count(db) == 2


def test_emby_same_time_different_device_is_a_different_play(db, tmp_path):
    b.backfill_emby(
        dump(
            tmp_path, emby=[emby_row("2023-01-01 10:00:00", device="Mac"), emby_row("2023-01-01 10:00:00", device="TV")]
        ),
        apply=True,
    )
    assert emby_count(db) == 2


def test_main_only_flag(db, tmp_path, monkeypatch):
    path = dump(tmp_path, drama=[mdl_row(1)], emby=[emby_row("2023-01-01 10:00:00")])
    monkeypatch.setattr("sys.argv", ["x", path, "--apply", "--only", "mdl"])
    b.main()
    assert counts(db)["drama"] == 1 and emby_count(db) == 0
    monkeypatch.setattr("sys.argv", ["x", path, "--apply", "--only", "emby"])
    b.main()
    assert emby_count(db) == 1
