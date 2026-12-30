# pylint: disable=redefined-outer-name,unused-argument,protected-access,import-outside-toplevel,line-too-long,use-implicit-booleaness-not-comparison
# (pytest fixtures are injected by parameter name, tests poke at module internals, and the data tables are wide)
"""Test setup. Needs a throwaway Postgres (never point this at a real database: tables are dropped).

    docker run -d --name mdl-pytest -e POSTGRES_PASSWORD=t -p 127.0.0.1:55436:5432 postgres:17-alpine
    TEST_PG_PORT=55436 pytest tests

Without a reachable server the database tests are skipped; the rest still run.
"""

import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "python_scripts"))

PG = {
    "host": os.getenv("TEST_PG_HOST", "127.0.0.1"),
    "port": os.getenv("TEST_PG_PORT", "55436"),
    "user": os.getenv("TEST_PG_USER", "postgres"),
    "password": os.getenv("TEST_PG_PASSWORD", "t"),
}
MDL_DB, EMBY_DB = "mdl_test", "emby_test"

# The schema as first released (before checked_ts / title_history), so migrations are exercised too.
MDL_DDL = """
CREATE TABLE drama (
    id integer PRIMARY KEY, title text, episodes integer, ranking integer, best_ranking integer,
    popularity integer, best_popularity integer, country text, content_type text, record_type text,
    synopsis text, released_at date, url text, genres text, thumbnail text, cover text,
    rating numeric(4,2), best_rating numeric(4,2), insert_ts timestamp, update_ts timestamp);
CREATE TABLE tv (LIKE drama INCLUDING ALL);
CREATE TABLE movie (LIKE drama INCLUDING ALL);
"""
EMBY_DDL = """
CREATE TABLE playbackactivity (
    datecreated timestamp, username text, itemid bigint, itemtype text, itemname text,
    playbackmethod text, clientname text, devicename text, playduration integer,
    pauseduration integer, remoteaddress text);
"""


def _connect(dbname):
    import psycopg2

    return psycopg2.connect(dbname=dbname, connect_timeout=3, **PG)


@pytest.fixture(scope="session")
def pg_server():
    try:
        admin = _connect("postgres")
    except Exception as e:  # no server: skip DB tests
        pytest.skip(f"no test Postgres reachable ({e})")
    admin.autocommit = True
    with admin.cursor() as cur:
        for name in (MDL_DB, EMBY_DB):
            cur.execute("SELECT 1 FROM pg_database WHERE datname = %s", (name,))
            if cur.fetchone() is None:
                cur.execute(f"CREATE DATABASE {name}")
    admin.close()


@pytest.fixture
def db(pg_server, monkeypatch):
    """Fresh first-release schema in both test databases, scripts pointed at them."""
    for name, ddl in ((MDL_DB, MDL_DDL), (EMBY_DB, EMBY_DDL)):
        conn = _connect(name)
        with conn, conn.cursor() as cur:
            cur.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public;")
            cur.execute(ddl)
        conn.close()
    for key, value in {
        "PG_HOST": PG["host"],
        "PG_PORT": PG["port"],
        "PG_USER": PG["user"],
        "PG_PASSWORD": PG["password"],
        "MDL_DB_NAME": MDL_DB,
        "EMBY_DB_NAME": EMBY_DB,
    }.items():
        monkeypatch.setenv(key, value)

    class Helper:
        def q(self, sql, args=None, database=MDL_DB):
            conn = _connect(database)
            try:
                with conn, conn.cursor() as cur:
                    cur.execute(sql, args)
                    return cur.fetchall() if cur.description else None
            finally:
                conn.close()

        def one(self, sql, args=None, database=MDL_DB):
            return self.q(sql, args, database)[0][0]

    return Helper()


def item(item_id=1, kind="Drama", **over):
    """A calendar item as parse_calendar() returns it."""
    base = {
        "id": item_id,
        "title": f"Show {item_id}",
        "url": f"/{item_id}-show-{item_id}",
        "type": kind,
        "content_type": f"Korean {kind}",
        "country": "South Korea",
        "episodes": None,
        "ranking": 100,
        "popularity": 200,
        "rating": 8.5,
        "released_at": "2026-10-01",
        "synopsis": "Cut off synopsis...",
        "genres": "Romance, Drama",
        "cover": "https://i.mydramalist.com/x_4c.jpg",
        "thumbnail": "https://i.mydramalist.com/x_4t.jpg",
    }
    base.update(over)
    return base


@pytest.fixture
def make_item():
    return item


@pytest.fixture
def logs():
    """Everything the scripts log during the test, formatted like the real log."""
    import io
    import logging
    import mdl_logging

    log = mdl_logging.get_logger()
    buf = io.StringIO()
    handler = logging.StreamHandler(buf)
    handler.setFormatter(log.handlers[0].formatter)
    log.addHandler(handler)

    class Captured:
        @property
        def text(self):
            return buf.getvalue()

    yield Captured()
    log.removeHandler(handler)
