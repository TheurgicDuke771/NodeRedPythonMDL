# pylint: disable=redefined-outer-name,unused-argument,protected-access,import-outside-toplevel,line-too-long,use-implicit-booleaness-not-comparison
# (pytest fixtures are injected by parameter name, tests poke at module internals, and the data tables are wide)
"""The scripts whose stdout Node-RED parses as JSON: it must stay valid, whatever happens to the site or DB."""

import json
import os
import subprocess
import sys
import time

import pytest

from conftest import item

SCRIPTS = os.path.join(os.path.dirname(__file__), "..", "python_scripts")


def run(script, tmp_path, **env):
    e = {**os.environ, "PYTHONDONTWRITEBYTECODE": "1", "TMPDIR": str(tmp_path), **env}
    return subprocess.run(
        [sys.executable, os.path.join(SCRIPTS, script)],
        capture_output=True,
        text=True,
        check=False,
        env=e,
        cwd=str(tmp_path),
        timeout=60,
    )


def seed_cache(tmp_path, items, age=0):
    cache = tmp_path / "mdl_calendar_cache"
    cache.mkdir()
    now = time.localtime()
    path = cache / f"q{(now.tm_mon - 1) // 3 + 1}-{now.tm_year}.json"
    path.write_text(json.dumps(items))
    if age:
        os.utime(path, (time.time() - age, time.time() - age))
    return cache, path


def failed_marker(path):
    with open(str(path) + ".failed", "w", encoding="utf-8"):
        pass  # a fresh failure marker makes the fetch skip the network


def items():
    out = []
    for i in range(1, 40):
        country = ["South Korea", "China", "Japan"][i % 3]
        out.append(
            item(i, ["Drama", "Movie", "TV Show"][i % 3 if i % 5 else 0], country=country, ranking=i, title=f"T{i}")
        )
    return out


@pytest.mark.parametrize(
    "script,country", [("mdl_kdrama.py", "South Korea"), ("mdl_cdrama.py", "China"), ("mdl_jdrama.py", "Japan")]
)
def test_country_tables_are_valid_json_and_filtered(tmp_path, script, country):
    seed_cache(tmp_path, items())
    r = run(script, tmp_path)
    rows = json.loads(r.stdout)
    assert r.returncode == 0 and 0 < len(rows) <= 10
    # no DB in this test: the only log line allowed is the episode-count warning, and the table still renders
    assert all("Episode counts unavailable" in line for line in r.stderr.splitlines())
    assert [x["ranking"] for x in rows] == sorted(x["ranking"] for x in rows)
    assert all(
        set(x) == {"title", "episodes", "ranking", "genres", "rating"} and x["title"].startswith("<a href=")
        for x in rows
    )


@pytest.mark.parametrize(
    "script,country", [("mdl_kdrama.py", "South Korea"), ("mdl_cdrama.py", "China"), ("mdl_jdrama.py", "Japan")]
)
def test_unranked_titles_sort_last_and_ranks_are_whole_numbers(tmp_path, script, country):
    rows = [
        item(1, "Drama", country=country, ranking=None, title="Unranked"),
        item(2, "Drama", country=country, ranking=7, title="Seven"),
        item(3, "Drama", country=country, ranking=3, title="Three", rating=None),
    ]
    seed_cache(tmp_path, rows)
    out = run(script, tmp_path).stdout
    assert [r["ranking"] for r in json.loads(out)] == [3, 7, None]
    assert '"ranking":3,' in out and "3.0" not in out  # no 3.0 for a column that holds a missing value


def test_top_dramas_mix_countries_skip_movies_and_sort_by_rank(tmp_path):
    rows = [
        item(1, "Movie", country="China", ranking=1, title="A Movie"),
        item(2, "Drama", country="Japan", ranking=9, title="Nine"),
        item(3, "TV Show", country="South Korea", ranking=2, title="Two"),
        item(4, "Drama", country="China", ranking=5, title="Five"),
        item(5, "Drama", country="Thailand", ranking=None, title="Unranked"),
    ] + [item(10 + i, "Drama", country="Japan", ranking=20 + i, title=f"R{i}") for i in range(12)]
    seed_cache(tmp_path, rows)
    r = run("mdl_top_drama.py", tmp_path)
    out = json.loads(r.stdout)
    assert [x["ranking"] for x in out] == [2, 5, 9] + list(range(20, 27))  # ten rows, no movie, ranked first
    assert [x["country"] for x in out[:3]] == ["South Korea", "China", "Japan"]
    assert set(out[0]) == {"title", "country", "episodes", "ranking", "genres", "rating"}
    assert '"ranking":2,' in r.stdout and "2.0" not in r.stdout


def test_chart_counts_non_movies_by_country(tmp_path):
    seed_cache(tmp_path, items())
    chart = json.loads(run("mdl_chart.py", tmp_path).stdout)
    assert chart[0]["series"] == ["No Of Dramas"] and sum(chart[0]["data"][0]) == len(
        [i for i in items() if i["type"] != "Movie"]
    )


@pytest.mark.parametrize(
    "script", ["mdl_kdrama.py", "mdl_cdrama.py", "mdl_jdrama.py", "mdl_top_drama.py", "mdl_chart.py"]
)
def test_site_down_and_no_cache_prints_empty_list_not_a_crash(tmp_path, script):
    (tmp_path / "mdl_calendar_cache").mkdir()
    failed_marker(
        tmp_path / "mdl_calendar_cache" / f"q{(time.localtime().tm_mon - 1) // 3 + 1}-{time.localtime().tm_year}.json"
    )
    r = run(script, tmp_path)
    assert r.returncode == 0 and json.loads(r.stdout) == [] and "ERROR" in r.stderr and "ERROR" not in r.stdout


@pytest.mark.parametrize("script", ["mdl_kdrama.py", "mdl_chart.py"])
def test_site_down_with_stale_cache_serves_it_and_keeps_stdout_clean(tmp_path, script):
    _, path = seed_cache(tmp_path, items(), age=3 * 3600)
    failed_marker(path)
    r = run(script, tmp_path)
    assert json.loads(r.stdout) and "Using cached data" in r.stderr and "WARNING" not in r.stdout


def test_no_matching_country_prints_empty_list(tmp_path):
    seed_cache(tmp_path, [item(1, country="Thailand")])
    assert json.loads(run("mdl_kdrama.py", tmp_path).stdout) == []


@pytest.mark.parametrize("script", ["emby_date.py", "emby_item_total.py", "emby_table.py"])
def test_emby_dashboards_emit_json(db, tmp_path, script):
    db.q(
        """INSERT INTO playbackactivity (datecreated, username, itemid, itemtype, itemname, devicename, playduration, pauseduration)
            SELECT now() - make_interval(hours => g), 'u', g, CASE WHEN g % 2 = 0 THEN 'Movie' ELSE 'Episode' END, 'Item ' || g, 'Mac', 3600, 60
            FROM generate_series(1, 30) g""",
        database="emby_test",
    )
    env = {k: os.environ[k] for k in ("PG_HOST", "PG_PORT", "PG_USER", "PG_PASSWORD", "EMBY_DB_NAME", "MDL_DB_NAME")}
    r = run(script, tmp_path, **env)
    assert json.loads(r.stdout) and r.returncode == 0


@pytest.mark.parametrize("script", ["emby_date.py", "emby_item_total.py", "emby_table.py"])
def test_emby_dashboards_with_database_down_log_the_real_error_and_keep_json(db, tmp_path, script):
    env = {k: os.environ[k] for k in ("PG_USER", "PG_PASSWORD", "EMBY_DB_NAME", "MDL_DB_NAME")}
    r = run(script, tmp_path, PG_HOST="127.0.0.1", PG_PORT="1", PG_CONNECT_TIMEOUT="2", **env)
    assert (
        json.loads(r.stdout) == []
        and "NameError" not in r.stderr
        and "ERROR" in r.stderr
        and "connect" in r.stderr.lower()
    )
