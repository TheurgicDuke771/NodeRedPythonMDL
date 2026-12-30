# pylint: disable=redefined-outer-name,unused-argument,protected-access,import-outside-toplevel,line-too-long,use-implicit-booleaness-not-comparison
# (pytest fixtures are injected by parameter name, tests poke at module internals, and the data tables are wide)
"""Dashboard insight views built from the MDL tables (real Postgres, seeded with small known data)."""

import json
from datetime import date, timedelta

import pytest

from helpers import COLS

import insights_core
import insights_mdl
from mdl_schema import ensure_mdl_schema

TODAY = date.today()


@pytest.fixture
def mdl(db):
    """The migrated schema plus a helper to add titles / history rows."""
    import psycopg2
    from conftest import MDL_DB, PG

    conn = psycopg2.connect(dbname=MDL_DB, **PG)
    with conn, conn.cursor() as cur:
        ensure_mdl_schema(cur)
    conn.close()

    class Seed:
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

        def history(self, item_id, day, ranking=None, popularity=None, rating=None):
            db.q(
                "INSERT INTO title_history (id, snapshot_date, ranking, popularity, rating) VALUES (%s,%s,%s,%s,%s)",
                (item_id, day, ranking, popularity, rating),
            )

    return Seed()


def call(name, **params):
    """Run a view the way dash_insight does (insights_core.run) and parse its JSON."""
    return json.loads(insights_core.run(dict(params, view=name)))


def rows(result):
    return result["rows"]


# ---- catalogue -------------------------------------------------------------------------------------------------


def test_genre_mix_is_a_share_of_each_countrys_ranked_titles(mdl):
    for i in range(1, 5):  # 4 Korean dramas: 3 romance, 1 thriller
        mdl.title(i, ranking=i, genres="Romance, Drama" if i < 4 else "Thriller")
    mdl.title(10, ranking=1, country="China", genres="Historical")
    mdl.title(11, ranking=None, genres="Romance")  # unranked: ignored
    out = call("genre_mix", top=500)[0]
    assert out["series"][:2] == ["South Korea", "China"]
    k = out["data"][0]
    assert k[out["labels"].index("Romance")] == 75.0 and k[out["labels"].index("Thriller")] == 25.0
    assert out["data"][1][out["labels"].index("Historical")] == 100.0


def test_genre_mix_top_n_is_per_country_and_movies_are_excluded_from_series(mdl):
    for i in range(1, 5):
        mdl.title(i, ranking=i, genres="Romance" if i <= 2 else "Comedy")
    mdl.title(20, table="movie", ranking=1, record_type="Movie", genres="Horror")
    out = call("genre_mix", top=2)[0]
    assert "Comedy" not in out["labels"] and "Horror" not in out["labels"]
    assert call("genre_mix", top=2, kind="Movie")[0]["labels"] == ["Horror"]


def test_genre_mix_country_filter_shows_only_that_country(mdl):
    mdl.title(1, ranking=1, genres="Romance")
    mdl.title(2, ranking=1, country="China", genres="Historical")
    out = call("genre_mix", country="China")[0]
    assert out["series"] == ["China"] and out["labels"] == ["Historical"]
    assert call("genre_mix", country="Atlantis")[0]["series"] == ["South Korea", "China", "Japan"]


def test_genre_mix_handles_unspaced_genres_and_placeholder(mdl):
    mdl.title(1, ranking=1, genres="Music,Documentary")
    mdl.title(2, ranking=2, genres="Default")
    labels = call("genre_mix")[0]["labels"]
    assert set(labels) == {"Music", "Documentary"}


def test_episode_buckets(mdl):
    for i, eps in enumerate([1, 4, 5, 12, 16, 16, 20, 25, 40, 80, 0, None], start=1):
        mdl.title(i, episodes=eps)
    out = call("episodes_hist")[0]
    assert dict(zip(out["labels"], out["data"][0])) == {
        "1-4": 2,
        "5-8": 1,
        "9-12": 1,
        "13-16": 2,
        "17-20": 1,
        "21-30": 1,
        "31-50": 1,
        "51+": 1,
    }


def test_rating_by_length_averages_rated_titles_only(mdl):
    mdl.title(1, episodes=16, rating=8.0)
    mdl.title(2, episodes=14, rating=9.0)
    mdl.title(3, episodes=15, rating=0)  # unrated: ignored
    out = call("rating_by_length")[0]
    i = [n for n, label in enumerate(out["labels"]) if label.startswith("13-16")][0]
    assert out["data"][0][i] == 8.5 and "n=2" in out["labels"][i]


def test_year_trend_ignores_placeholder_years_and_filters(mdl):
    mdl.title(1, released_at=date(2023, 5, 1))
    mdl.title(2, released_at=date(2023, 6, 1))
    mdl.title(3, released_at=date(9999, 12, 31))
    mdl.title(4, released_at=date(2022, 1, 1), country="China")
    out = call("year_trend")[0]
    assert dict(zip(out["labels"], out["data"][0])) == {"2022": 1, "2023": 2}
    assert call("year_trend", country="China")[0]["labels"] == ["2022"]


def test_type_mix_counts_by_type(mdl):
    mdl.title(1)
    mdl.title(2)
    mdl.title(3, record_type="Special")
    mdl.title(4, table="movie", record_type="Movie", country="Japan")
    out = call("type_mix")[0]
    assert dict(zip(out["labels"], out["data"][0])) == {"Drama": 2, "Special": 1, "Movie": 1}
    assert out["labels"][0] == "Drama"  # biggest slice first


# ---- data health -----------------------------------------------------------------------------------------------


def test_freshness_buckets_and_gaps(mdl, db):
    for i, days_ago in ((1, None), (2, 0), (3, 3), (4, 20), (5, 60), (6, 200)):
        mdl.title(i)
        if days_ago is not None:
            db.q("UPDATE drama SET checked_ts = now() - make_interval(days => %s) WHERE id = %s", (days_ago, i))
    db.q("UPDATE drama SET episodes = NULL WHERE id = 2")
    db.q("UPDATE drama SET episodes = 0, synopsis = 'No synopsis available' WHERE id = 3")
    out = call("freshness")
    assert out["chart"][0]["labels"] == list(insights_mdl.AGE_BUCKETS)
    assert out["chart"][0]["data"][out["chart"][0]["series"].index("drama")] == [1, 1, 1, 1, 1, 1]
    summary = {r["table"]: r for r in rows(out["summary"])}["drama"]
    assert (summary["rows"], summary["no_episode_count"], summary["zero_episodes"]) == (6, 1, 1)
    assert summary["missing_synopsis"] == 1


def test_unannounced_modes(mdl):
    mdl.title(1, episodes=0, released_at=date(2020, 1, 1))
    mdl.title(2, episodes=12, released_at=TODAY + timedelta(days=30))
    mdl.title(3, episodes=12, released_at=date(9999, 12, 31))  # placeholder date is not "upcoming"
    mdl.title(4, episodes=12, released_at=date(2020, 1, 1))

    def ids(**p):
        return {r["title"] for r in rows(call("unannounced", **p))}

    assert ids(mode="No episode count") == {"Show 1"}
    assert ids(mode="Upcoming") == {"Show 2"}
    assert ids() == {"Show 1", "Show 2"}


# ---- movement --------------------------------------------------------------------------------------------------


def seed_movement(mdl):
    mdl.title(1, ranking=50, rating=8.5, popularity=60)  # climbed 400 -> 50
    mdl.title(2, ranking=900, rating=7.0, popularity=90)  # fell 100 -> 900
    mdl.title(3, ranking=10, country="China", rating=9.0)  # one snapshot only: no movement
    for item_id, before, after in ((1, 400, 50), (2, 100, 900)):
        mdl.history(item_id, date(2025, 5, 19), ranking=before, popularity=before, rating=7.5)
        mdl.history(
            item_id, TODAY - timedelta(days=2), ranking=after, popularity=after, rating=8.5 if item_id == 1 else 7.0
        )
    mdl.history(3, date(2025, 5, 19), ranking=10)


def test_movers_ranking_improved_and_declined(mdl):
    seed_movement(mdl)
    better = rows(call("movers", metric="Ranking", direction="Improved"))
    assert [(r["title"], r["before"], r["after"], r["change"]) for r in better][0] == ("Show 1", 400.0, 50.0, 350.0)
    assert [r["title"] for r in better] == ["Show 1", "Show 2"]  # ordered by improvement; the faller shows -800
    worse = rows(call("movers", metric="Ranking", direction="Declined"))
    assert (worse[0]["title"], worse[0]["change"]) == ("Show 2", -800.0)


def test_movers_skip_titles_that_were_unranked_before(mdl):
    """A NULL in the history means 'not ranked then', so there is nothing to compare with."""
    mdl.title(1, ranking=50, popularity=60)
    mdl.history(1, date(2025, 5, 19), ranking=None, popularity=None, rating=7.0)
    mdl.history(1, TODAY - timedelta(days=2), ranking=50, popularity=60, rating=7.0)
    mdl.title(2, ranking=40, popularity=70)
    mdl.history(2, date(2025, 5, 19), ranking=300, popularity=900)
    mdl.history(2, TODAY - timedelta(days=2), ranking=40, popularity=70)
    for metric in ("Ranking", "Popularity"):
        assert [r["title"] for r in rows(call("movers", metric=metric))] == ["Show 2"], metric
    trend = call("title_trend", query="Show 1")
    assert {p["y"] for p in trend["ranking"][0]["data"][0]} == {50.0}  # the NULL point is not drawn


def test_movers_rating_is_higher_is_better(mdl):
    seed_movement(mdl)
    up = rows(call("movers", metric="Rating", direction="Improved"))
    assert (up[0]["title"], up[0]["change"]) == ("Show 1", 1.0)
    down = rows(call("movers", metric="Rating", direction="Declined"))
    assert (down[0]["title"], down[0]["change"]) == ("Show 2", -0.5)


def test_movers_window_filter_and_baseline(mdl):
    seed_movement(mdl)
    # both changes happened 2 days ago, so a 7-day window sees them, with the pre-window value as the baseline
    assert {r["title"] for r in rows(call("movers", window="7 days"))} == {"Show 1", "Show 2"}
    assert rows(call("movers", window="7 days", metric="Ranking"))[0]["before"] == 400.0
    mdl.history(1, TODAY - timedelta(days=400), ranking=999)
    # an old change is outside a 30-day window: only titles with a change inside the window are listed
    mdl.title(7, ranking=5)
    mdl.history(7, date(2025, 6, 1), ranking=80)
    mdl.history(7, TODAY - timedelta(days=200), ranking=5)
    assert "Show 7" not in {r["title"] for r in rows(call("movers", window="30 days"))}
    assert "Show 7" in {r["title"] for r in rows(call("movers", window="1 year"))}


def test_movers_country_filter_and_unknown_choices_fall_back(mdl):
    seed_movement(mdl)
    mdl.title(9, ranking=5, country="China")
    mdl.history(9, date(2025, 5, 19), ranking=500)
    mdl.history(9, TODAY - timedelta(days=1), ranking=5)
    assert [r["title"] for r in rows(call("movers", country="China"))] == ["Show 9"]
    odd = call("movers", metric="1; DROP TABLE drama", window="x", direction="y", country="' OR 1=1 --")
    assert {r["title"] for r in rows(odd)} == {"Show 1", "Show 2", "Show 9"}


def test_title_trend_best_match_and_history(mdl):
    mdl.title(1, title="Love Story", ranking=10, popularity=20, rating=9.0)
    mdl.title(2, title="Love Story 2", ranking=None, popularity=None, rating=None)
    mdl.history(1, date(2025, 5, 19), ranking=400, popularity=500, rating=8.0)
    mdl.history(1, date(2026, 1, 5), ranking=100, popularity=300, rating=8.6)
    out = call("title_trend", query="love story")
    assert out["found"] and out["message"].startswith("Love Story (South Korea, Drama): 2 recorded change(s).")
    assert "Love Story 2" in out["message"]
    pts = out["ranking"][0]["data"][0]
    assert [p["y"] for p in pts] == [400.0, 100.0, 10.0]  # history then today's value
    assert pts[0]["x"] < pts[1]["x"] < pts[2]["x"] and out["rating"][0]["data"][0][-1]["y"] == 9.0


def test_title_trend_messages_and_wildcards(mdl):
    mdl.title(1, title="100% Real")
    assert call("title_trend", query="")["found"] is False
    assert "No title matches" in call("title_trend", query="nothing here")["message"]
    assert call("title_trend", query="100%")["found"] is True
    assert call("title_trend", query="%")["found"] is False  # a bare wildcard does not match everything


def test_rising_only_recent_and_ranked(mdl):
    mdl.title(1, released_at=TODAY - timedelta(days=30), ranking=5)
    mdl.title(2, released_at=TODAY - timedelta(days=30), ranking=None)
    mdl.title(3, released_at=TODAY - timedelta(days=900), ranking=1)
    mdl.title(4, released_at=TODAY - timedelta(days=10), ranking=900)
    out = rows(call("rising", days=180, top=500))
    assert [(r["title"], r["age_days"]) for r in out] == [("Show 1", 30)]
    assert {r["title"] for r in rows(call("rising", days=180, top=1000))} == {"Show 1", "Show 4"}


def test_peak_vs_now(mdl):
    mdl.title(1, best_ranking=20, ranking=700)  # slipped 680
    mdl.title(2, best_ranking=20, ranking=30)  # barely moved
    mdl.title(3, best_ranking=5000, ranking=9000)  # never a top-500 title
    mdl.title(4, best_ranking=20, ranking=None)  # currently unranked: not comparable
    out = rows(call("peak_vs_now", peak=500, min_slip=100))
    assert [(r["title"], r["slip"]) for r in out] == [("Show 1", 680)]


# ---- the runner ------------------------------------------------------------------------------------------------


def test_every_view_returns_the_declared_shape_on_empty_tables(mdl):
    for name, (kind, _fn) in insights_core.VIEWS.items():
        out = call(name)
        if kind == "table":
            assert set(out) == {"columns", "rows"} and out["rows"] == [], name
        elif kind == "chart":
            assert isinstance(out, list), name
        else:
            assert isinstance(out, dict), name


def test_a_failing_view_prints_an_empty_result_of_the_right_shape(monkeypatch, logs):
    monkeypatch.setenv("PG_HOST", "127.0.0.1")
    monkeypatch.setenv("PG_PORT", "1")  # nothing listens here
    out = json.loads(insights_core.run({"view": "movers"}))
    assert out == {"columns": [], "rows": []} and "view movers failed" in logs.text
    assert json.loads(insights_core.run({"view": "genre_mix"})) == []


def test_unknown_view_raises(logs):
    with pytest.raises(ValueError, match="unknown view"):
        insights_core.run({"view": "nope"})


def test_script_prints_json_and_rejects_bad_requests():
    import os
    import subprocess
    import sys

    script = os.path.join(os.path.dirname(__file__), "..", "python_scripts", "dash_insight.py")
    cwd = os.path.dirname(script)

    def run(arg):
        return subprocess.run(
            [sys.executable, script, arg],
            cwd=cwd,
            capture_output=True,
            text=True,
            check=False,
            env={**os.environ, "PG_PORT": "1", "PG_CONNECT_TIMEOUT": "1"},
        )

    for bad in ("not json", '{"view": "nope"}', "[1]"):
        r = run(bad)
        assert r.returncode == 1 and r.stdout.strip() == "[]" and "ERROR" in r.stderr, bad
    r = run('{"view": "episodes_hist"}')  # DB unreachable: still valid JSON, error on stderr only
    assert r.returncode == 0 and json.loads(r.stdout) == [] and "view episodes_hist failed" in r.stderr


def test_param_helpers():
    assert insights_core.integer({"n": "50"}, "n", 5, 1, 10) == 10
    assert insights_core.integer({"n": "abc"}, "n", 5, 1, 10) == 5
    assert insights_core.integer({}, "n", 5, 1, 10) == 5
    assert insights_core.choice({"c": "x"}, "c", ("a", "b"), "a") == "a"
    assert insights_core.norm_title("Moonshine (KR)") == insights_core.norm_title("moonshine") == "moonshine"
    assert insights_core.norm_title("Shooting Stars (2022)") == "shootingstars"
    assert insights_core.split_genres("Music,Documentary, Default") == ["Music", "Documentary"]
