"""Schema pieces added after the first release. Every call is safe to repeat (IF NOT EXISTS / checked first)."""

TABLES = ("tv", "drama", "movie")

# Column order of tv / drama / movie (checked_ts is added by ensure_mdl_schema on older databases).
COLUMNS = (
    "id",
    "title",
    "episodes",
    "ranking",
    "best_ranking",
    "popularity",
    "best_popularity",
    "country",
    "content_type",
    "record_type",
    "synopsis",
    "released_at",
    "url",
    "genres",
    "thumbnail",
    "cover",
    "rating",
    "best_rating",
    "insert_ts",
    "update_ts",
    "checked_ts",
)

# "Not ranked" and "not rated" are stored as NULL, in the tables and in title_history. Older data used 999999
# (and the old dump 99999) for "not ranked" and 0 for "not rated"; mdl_clean_placeholders.py converted those rows.
DUMP_UNRANKED = (99999, 999999)  # only the old dump still holds these; mdl_dump_backfill.py turns them into NULL
UNKNOWN_DATE = "9999-12-31"  # release date when MDL gives none (it used 2099-12-31 until mdl_clean_placeholders.py)
OLD_UNKNOWN_DATE = "2099-12-31"
RANK_LIMIT = 999999  # the previous scraper's "not ranked" default: nothing at or above it is a real rank


def clean_rank(value):
    """A ranking or popularity as a whole number >= 1, or None (missing, 0, text, fractions, the old 999999)."""
    if isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return int(number) if number.is_integer() and 0 < number < RANK_LIMIT else None


def clean_count(value, limit=10000):
    """An episode count: a whole number from 0 to limit, or None."""
    if isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return int(number) if number.is_integer() and 0 <= number < limit else None


def clean_id(value):
    """A title id that fits the integer column, or None."""
    number = clean_count(value, limit=2**31)
    return number if number else None


def clean_text(value, default):
    """Text for a column. NUL characters are dropped (PostgreSQL rejects them, which would fail the whole batch)
    and empty text becomes the default."""
    text = "" if value is None else str(value).replace("\x00", "").strip()
    return text or default


def clean_rating(value):
    """A rating between 0 (exclusive) and 10 with two decimals, or None (missing, 0, text, out of range)."""
    if isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return round(number, 2) if 0 < number <= 10 else None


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
    cur.execute("""
        CREATE TABLE IF NOT EXISTS title_history (
            id            integer NOT NULL,
            snapshot_date date    NOT NULL,
            ranking       integer,
            popularity    integer,
            rating        numeric(4,2),
            PRIMARY KEY (id, snapshot_date)
        )
        """)
