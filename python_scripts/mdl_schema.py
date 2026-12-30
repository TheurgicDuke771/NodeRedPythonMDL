"""Schema pieces added after the first release. Every call is safe to repeat (IF NOT EXISTS / checked first)."""

TABLES = ("tv", "drama", "movie")

# Column order of tv / drama / movie (checked_ts is added by ensure_mdl_schema on older databases).
COLUMNS = (
    "id", "title", "episodes", "ranking", "best_ranking", "popularity", "best_popularity",
    "country", "content_type", "record_type", "synopsis", "released_at", "url", "genres",
    "thumbnail", "cover", "rating", "best_rating", "insert_ts", "update_ts", "checked_ts",
)

# 999999 is the "not ranked" placeholder used in the tables; history stores it as NULL.
UNRANKED = 999999


def ensure_mdl_schema(cur) -> None:
    """checked_ts = when the title was last seen on the calendar / verified on its page.
    update_ts now means "last time the data actually changed".
    title_history = one row per title each time its ranking, popularity or rating changes."""
    for table in TABLES:
        # ALTER takes a heavy lock even when the column exists, so look first.
        cur.execute(
            "SELECT 1 FROM information_schema.columns WHERE table_name = %s AND column_name = 'checked_ts'",
            (table,),
        )
        if cur.fetchone() is None:
            cur.execute(f"ALTER TABLE {table} ADD COLUMN checked_ts timestamp")
            cur.execute(f"UPDATE {table} SET checked_ts = update_ts")
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS title_history (
            id            integer NOT NULL,
            snapshot_date date    NOT NULL,
            ranking       integer,
            popularity    integer,
            rating        numeric(4,2),
            PRIMARY KEY (id, snapshot_date)
        )
        """
    )
