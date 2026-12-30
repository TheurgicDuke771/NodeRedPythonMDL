# pylint: disable=redefined-outer-name,unused-argument,protected-access,import-outside-toplevel,line-too-long,use-implicit-booleaness-not-comparison
# (pytest fixtures are injected by parameter name, tests poke at module internals, and the data tables are wide)
"""Dashboard insight views built from Emby playback history, and the Emby x MDL ones (real Postgres, small seeds)."""

import json
from datetime import date, datetime, timedelta

import pytest

from helpers import COLS

import insights_core
import insights_emby
import insights_mdl  # noqa: F401  # pylint: disable=unused-import
from mdl_schema import ensure_mdl_schema


@pytest.fixture
def env(db):
    """Migrated MDL schema + helpers to add plays and titles."""
    import psycopg2
    from conftest import MDL_DB, PG

    conn = psycopg2.connect(dbname=MDL_DB, **PG)
    with conn, conn.cursor() as cur:
        ensure_mdl_schema(cur)
    conn.close()

    class Seed:
        play_id = 0

        def play(
            self,
            when,
            name="Show A - s01e01 - Pilot",
            kind="Episode",
            user="amy",
            device="TV",
            client="App",
            minutes=40,
            item_id=None,
        ):
            Seed.play_id += 1
            db.q(
                "INSERT INTO playbackactivity (datecreated, username, itemid, itemtype, itemname, devicename, clientname, "
                "playduration, pauseduration) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                (when, user, item_id or Seed.play_id, kind, name, device, client, minutes * 60, 0),
                database="emby_test",
            )

        def title(self, item_id, table="drama", **over):
            row = {
                "id": item_id,
                "title": f"Show {item_id}",
                "episodes": 16,
                "ranking": 100,
                "best_ranking": 100,
                "popularity": 200,
                "best_popularity": 200,
                "country": "South Korea",
                "content_type": "Korean Drama",
                "record_type": "Drama",
                "synopsis": "A synopsis.",
                "released_at": date(2024, 1, 1),
                "url": f"/{item_id}-show-{item_id}",
                "genres": "Romance, Drama",
                "rating": 8.0,
                "best_rating": 8.0,
                "insert_ts": "2026-01-01",
                "update_ts": "2026-01-01",
                "checked_ts": None,
            }
            row.update(over)
            db.q(
                f"INSERT INTO {table} ({', '.join(COLS)}) VALUES ({', '.join(['%s'] * len(COLS))})",
                [row[c] for c in COLS],
            )

    return Seed()


def call(name, **params):
    return json.loads(insights_core.run(dict(params, view=name)))


def rows(result):
    return result["rows"]


def episodes(env, show, count, start, user="amy", minutes=40):
    for n in range(count):
        env.play(
            start + timedelta(days=n),
            f"{show} - s01e{n + 1:02d} - Ep {n + 1}",
            user=user,
            minutes=minutes,
            item_id=hash((show, n)) % 10**9,
        )


def test_series_name_parsing():
    assert insights_emby.series_name("Episode", "Carnival Row - s01e04 - The Joining") == "Carnival Row"
    assert insights_emby.series_name("Episode", "Show - Part 2 - s02E10 - x") == "Show - Part 2"
    assert insights_emby.series_name("Movie", "Aladdin") == "Aladdin"
    assert insights_emby.series_name("Episode", "No season marker") == "No season marker"
    assert insights_emby.series_name("Movie", None) == "(unknown)"


def test_options_lists_users(env):
    env.play(datetime(2026, 1, 5, 20), user="zed")
    env.play(datetime(2026, 1, 5, 21), user="amy")
    assert call("emby_options")["users"] == ["All", "amy", "zed"]


def test_heatmap_maps_weekday_and_hour_and_uses_active_minutes(env):
    env.play(datetime(2026, 1, 5, 20, 15), minutes=90)  # Monday 20:00
    env.play(datetime(2026, 1, 11, 9, 0), minutes=30)  # Sunday 09:00
    env.play(datetime(2026, 1, 6, 12, 0), kind="Audio", name="Song", minutes=600)  # music: not in the default group
    out = call("watch_heatmap")
    assert out["matrix"][0][20] == 1.5 and out["matrix"][6][9] == 0.5
    assert out["max"] == 1.5 and "2.0 hours in total" in out["message"] and "Mon 20:00" in out["message"]
    assert call("watch_heatmap", group="Music")["matrix"][1][12] == 10.0
    assert sum(map(sum, call("watch_heatmap", group="All")["matrix"])) == 12.0


def test_pause_time_is_not_counted(env, db):
    env.play(datetime(2026, 1, 5, 20), minutes=60)
    db.q("UPDATE playbackactivity SET pauseduration = 2400", database="emby_test")
    assert call("watch_heatmap")["matrix"][0][20] == round(20 / 60, 2)


def test_user_filter_is_exact_and_injection_safe(env):
    env.play(datetime(2026, 1, 5, 20), user="amy", minutes=60)
    env.play(datetime(2026, 1, 5, 21), user="bob", minutes=30)
    assert sum(map(sum, call("watch_heatmap", user="bob")["matrix"])) == 0.5
    assert sum(map(sum, call("watch_heatmap", user="All")["matrix"])) == 1.5
    assert sum(map(sum, call("watch_heatmap", user="' OR 1=1 --")["matrix"])) == 0


def test_range_filter(env):
    env.play(datetime.now() - timedelta(days=10), minutes=60)
    env.play(datetime.now() - timedelta(days=200), minutes=60)
    env.play(datetime.now() - timedelta(days=800), minutes=60)
    totals = {
        r: sum(map(sum, call("watch_heatmap", range=r)["matrix"]))
        for r in ("3 months", "12 months", "24 months", "All time")
    }
    assert totals == {"3 months": 1.0, "12 months": 2.0, "24 months": 2.0, "All time": 3.0}


def test_watch_hours_fills_empty_months_and_splits(env):
    env.play(datetime(2026, 1, 5, 20), user="amy", minutes=60)
    env.play(datetime(2026, 3, 5, 20), user="amy", minutes=120)
    env.play(datetime(2026, 3, 6, 20), user="bob", minutes=60)
    plain = call("watch_hours")[0]
    assert plain["labels"] == ["2026-01", "2026-02", "2026-03"] and plain["data"][0] == [1.0, 0.0, 3.0]
    by_user = call("watch_hours", split="User")[0]
    assert dict(zip(by_user["series"], by_user["data"])) == {"amy": [1.0, 0.0, 2.0], "bob": [0.0, 0.0, 1.0]}
    weekly = call("watch_hours", grain="Week")[0]
    assert weekly["labels"][0] == "2026-01-05" and weekly["labels"][-1] == "2026-03-02" and len(weekly["labels"]) == 9
    assert sum(weekly["data"][0]) == 4.0


def test_watch_hours_top_five_plus_other_and_empty(env):
    assert call("watch_hours") == [{"series": ["Hours"], "data": [[]], "labels": []}]
    for i in range(7):
        env.play(datetime(2026, 1, 5, 10 + i), device=f"dev{i}", minutes=10 * (i + 1))
    out = call("watch_hours", split="Device")[0]
    assert len(out["series"]) == 6 and out["series"][-1] == "Other"
    assert out["data"][-1] == [round((10 + 20) / 60, 1)]  # the two smallest devices


def test_device_split_groups_small_ones_into_other(env):
    for i in range(10):
        env.play(datetime(2026, 1, 5, 8 + i), device=f"dev{i}", client="c", minutes=60 - i)
    by_device = call("device_split")[0]
    assert len(by_device["labels"]) == 9 and by_device["labels"][-1] == "Other"
    assert call("device_split", by="Client")[0]["labels"] == ["c"]
    assert call("device_split", by="Type")[0]["labels"] == ["Episode"]


def test_streaks_function():
    d = lambda n: date(2026, 1, n)  # noqa: E731  # pylint: disable=unnecessary-lambda-assignment
    assert insights_emby.streaks([], d(10)) == (0, None, 0)
    assert insights_emby.streaks([d(1), d(2), d(3), d(7), d(8)], d(8)) == (3, d(1), 2)  # still going today
    assert insights_emby.streaks([d(1), d(2), d(3), d(7), d(8)], d(9)) == (3, d(1), 2)  # ended yesterday
    assert insights_emby.streaks([d(1), d(2), d(3), d(7), d(8)], d(11)) == (3, d(1), 0)  # broken
    assert insights_emby.streaks([d(5)], d(5)) == (1, d(5), 1)


def test_binge_days_and_stats(env):
    base = datetime(2026, 1, 1, 20)
    for i in range(3):  # three days in a row, the second one heavy
        env.play(base + timedelta(days=i), "Alpha - s01e01 - a", minutes=60 if i != 1 else 240, item_id=100 + i)
    env.play(base + timedelta(days=1, hours=1), "Beta - s01e01 - b", minutes=60, item_id=200)
    env.play(base + timedelta(days=10), "Gamma", kind="Movie", minutes=30, item_id=300)
    out = call("binge")
    top = rows(out["table"])[0]
    assert (top["date"], top["hours"], top["titles"], top["most_watched"]) == ("2026-01-02", 5.0, 2, "Alpha")
    assert out["stats"]["active_days"] == 4 and out["stats"]["longest_streak_days"] == 3
    assert out["stats"]["longest_streak_start"] == "2026-01-01" and out["stats"]["current_streak_days"] == 0
    assert "Longest streak 3 day(s) from 2026-01-01" in out["message"]


# ---- joined with MDL -------------------------------------------------------------------------------------------


def test_top_watched_matches_mdl_titles_and_computes_completion(env):
    env.title(1, title="Moonshine", episodes=10, rating=8.2, genres="Romance")
    env.title(2, title="Moonshine", episodes=16, rating=6.0, ranking=None)  # same name, worse: not chosen
    env.title(3, table="movie", title="Aladdin", episodes=1, rating=7.0, record_type="Movie", ranking=5)
    episodes(env, "Moonshine (KR)", 5, datetime(2026, 1, 1, 20), minutes=60)
    env.play(datetime(2026, 1, 20, 20), "Aladdin", kind="Movie", minutes=90, item_id=999)
    env.play(datetime(2026, 1, 21, 20), "Stranger Things - s01e01 - a", minutes=50, item_id=998)
    out = call("top_watched")
    by_name = {r["name"]: r for r in rows(out["table"])}
    moon = by_name["Moonshine (KR)"]
    assert (
        moon["hours"],
        moon["episodes_watched"],
        moon["completion"],
        moon["mdl_title"],
        moon["mdl_episodes"],
        moon["rating"],
    ) == (5.0, 5, 50.0, "Moonshine", 10, 8.2)
    assert moon["days_span"] == 5 and moon["mdl_url"] == "/1-show-1"
    assert by_name["Aladdin"]["completion"] == 100.0 and by_name["Stranger Things"]["mdl_title"] is None
    assert [r["name"] for r in rows(out["table"])][0] == "Moonshine (KR)"  # most hours first
    assert out["message"].startswith("2 of 3 watched titles matched")


def test_completion_is_capped_and_unknown_when_mdl_has_no_count(env):
    env.title(1, title="Short", episodes=2)
    env.title(2, title="Unannounced", episodes=0)
    episodes(env, "Short", 4, datetime(2026, 1, 1, 20))
    episodes(env, "Unannounced", 3, datetime(2026, 1, 1, 20))
    by_name = {r["name"]: r for r in rows(call("top_watched")["table"])}
    assert by_name["Short"]["completion"] == 100.0 and by_name["Unannounced"]["completion"] is None
    assert by_name["Unannounced"]["mdl_episodes"] is None


def test_music_is_never_matched_or_listed(env):
    env.title(1, title="Song")
    env.play(datetime(2026, 1, 1, 20), "Song", kind="Audio", minutes=5)
    assert rows(call("top_watched")["table"]) == []


def test_backlog_excludes_watched_filters_and_scores_genre_fit(env):
    env.title(1, title="Seen Romance", episodes=10, genres="Romance", rating=9.0)
    env.title(2, title="New Romance", episodes=12, genres="Romance", rating=8.5, ranking=10)
    env.title(3, title="New Thriller", episodes=12, genres="Thriller", rating=8.9, ranking=5)
    env.title(4, title="Too Long", episodes=40, genres="Romance", rating=9.5, ranking=1)
    env.title(5, title="Low Rated", episodes=12, genres="Romance", rating=7.0, ranking=2)
    env.title(
        6,
        title="Not Out Yet",
        episodes=12,
        genres="Romance",
        rating=9.0,
        ranking=3,
        released_at=date.today() + timedelta(days=30),
    )
    env.title(
        7, title="Movie One", table="movie", record_type="Movie", episodes=1, genres="Romance", rating=8.9, ranking=4
    )
    episodes(env, "Seen Romance", 3, datetime(2026, 1, 1, 20))
    out = rows(call("backlog", max_episodes=16, min_rating_x10=80))
    assert [r["title"] for r in out] == [
        "New Romance",
        "New Thriller",
    ]  # watched / long / low / unreleased / movie dropped
    assert (out[0]["fit"], out[1]["fit"]) == (100.0, 0.0)
    assert [r["title"] for r in rows(call("backlog", genre="Thriller"))] == ["New Thriller"]
    assert "Movie One" in {r["title"] for r in rows(call("backlog", kind="Movie"))}
    assert [r["title"] for r in rows(call("backlog", min_rating_x10=88))] == ["New Thriller"]


def test_backlog_without_watch_history_still_lists_titles(env):
    env.title(1, title="Fresh", episodes=10, rating=9.0)
    out = rows(call("backlog"))
    assert [r["title"] for r in out] == ["Fresh"] and out[0]["fit"] is None


def test_every_emby_view_returns_its_shape_on_empty_tables(env):
    for name in ("emby_options", "watch_heatmap", "watch_hours", "device_split", "binge", "top_watched", "backlog"):
        kind = insights_core.VIEWS[name][0]
        out = call(name)
        assert isinstance(out, list if kind == "chart" else dict), name
