from datetime import datetime
from psycopg2.extras import execute_values
from db_connection import get_db_connection
from mdl_schema import (
    COLUMNS,
    TABLES,
    UNKNOWN_DATE,
    clean_count,
    clean_id,
    clean_rank,
    clean_rating,
    clean_text,
    ensure_mdl_schema,
)
from mdl_logging import get_logger

log = get_logger()


ETL_TIME = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
COLUMN_LIST = ", ".join(f'"{c}"' for c in COLUMNS)

# The calendar page only has a cut-off synopsis; keep a full one already stored from the show page.
CUT_OFF_SYNOPSIS = """("{t}"."synopsis" IS NULL OR "{t}"."synopsis" IN ('No synopsis available', 'Remove ads')
                       OR "{t}"."synopsis" LIKE '%%...')"""

# Columns whose change counts as "the data changed" (so update_ts moves); rankings are volatile but are data.
CHANGE_COLUMNS = (
    "title",
    "ranking",
    "popularity",
    "rating",
    "released_at",
    "genres",
    "country",
    "content_type",
    "record_type",
    "url",
    "cover",
)


def table_for(item_type: str) -> str:
    """MDL type -> table. Specials live with dramas; "TV Program" is the show page's name for "TV Show"."""
    if item_type == "Movie":
        return "movie"
    if item_type in ("Drama", "Special"):
        return "drama"
    return "tv"


def move_ids(cur, ids: list, table_name: str) -> int:
    """MDL can retype a title (TV Show -> Drama, Drama -> Movie, ...). Move the rows with these ids
    out of the other tables into table_name, keeping best_* history and insert_ts; the upsert that
    follows refreshes the rest. Returns how many rows moved."""
    moved = 0
    for other in TABLES:
        if other == table_name:
            continue
        cur.execute(
            f"INSERT INTO {table_name} ({COLUMN_LIST}) SELECT {COLUMN_LIST} FROM {other} "
            f'WHERE "id" = ANY(%s) ON CONFLICT ("id") DO NOTHING',
            (ids,),
        )
        cur.execute(f'DELETE FROM {other} WHERE "id" = ANY(%s) RETURNING "id"', (ids,))
        for (item_id,) in cur.fetchall():
            log.info(f"Moved id {item_id} from {other} to {table_name} (type changed on MDL)")
            moved += 1
    return moved


def move_if_reclassified(cur, item_id: int, table_name: str) -> None:
    move_ids(cur, [item_id], table_name)


def _to_row(item: dict) -> tuple:
    """One calendar item -> (table, values in COLUMNS order). Raises on an unusable item.

    Every value is checked here, once, so a bad one is cleaned or rejected instead of failing the whole batch."""
    item_id = clean_id(item.get("id"))
    if item_id is None:
        raise Exception(f"ID Not Found. {item}")
    item_type = clean_text(item.get("type"), "")
    if not item_type:
        raise Exception(f"Type Not Found. {item}")

    # not ranked / not rated is NULL; anything that is not a real number is treated the same way
    ranking = clean_rank(item.get("ranking"))
    popularity = clean_rank(item.get("popularity"))
    rating = clean_rating(item.get("rating"))
    released_at = item.get("released_at", UNKNOWN_DATE)
    try:
        datetime.strptime(released_at, "%Y-%m-%d")
    except Exception:
        released_at = UNKNOWN_DATE

    values = (
        item_id,
        clean_text(item.get("title"), "No working Title"),
        clean_count(item.get("episodes")),
        ranking,
        ranking,
        popularity,
        popularity,
        clean_text(item.get("country"), "Country Name Not Found"),
        clean_text(item.get("content_type"), "Content Type Not Found"),
        item_type,
        clean_text(item.get("synopsis"), "No synopsis available"),
        released_at,
        f"https://mydramalist.com{clean_text(item.get('url'), '')}",
        clean_text(item.get("genres"), "Default"),
        clean_text(item.get("thumbnail"), "https://i.mydramalist.com/_4t.jpg"),
        clean_text(item.get("cover"), "https://i.mydramalist.com/_4c.jpg"),
        rating,
        rating,
        ETL_TIME,
        ETL_TIME,
        ETL_TIME,
    )
    return table_for(item_type), values


def _upsert_sql(t: str) -> str:
    changed_old = ", ".join(f'"{t}"."{c}"' for c in CHANGE_COLUMNS)
    changed_new = ", ".join(f'EXCLUDED."{c}"' for c in CHANGE_COLUMNS)
    return f"""
        INSERT INTO {t} ({COLUMN_LIST}) VALUES %s
        ON CONFLICT ("id") DO UPDATE SET
            "title" = EXCLUDED."title",
            "episodes" = COALESCE(EXCLUDED."episodes", "{t}"."episodes"),
            "ranking" = EXCLUDED."ranking",
            "best_ranking" = LEAST("{t}"."best_ranking", EXCLUDED."ranking"),
            "popularity" = EXCLUDED."popularity",
            "best_popularity" = LEAST("{t}"."best_popularity", EXCLUDED."popularity"),
            "country" = EXCLUDED."country",
            "content_type" = EXCLUDED."content_type",
            "record_type" = EXCLUDED."record_type",
            "synopsis" = CASE WHEN {CUT_OFF_SYNOPSIS.format(t=t)} THEN EXCLUDED."synopsis" ELSE "{t}"."synopsis" END,
            "released_at" = EXCLUDED."released_at",
            "url" = EXCLUDED."url",
            "genres" = EXCLUDED."genres",
            "thumbnail" = EXCLUDED."thumbnail",
            "cover" = EXCLUDED."cover",
            "rating" = EXCLUDED."rating",
            "best_rating" = GREATEST("{t}"."best_rating", EXCLUDED."rating"),
            "update_ts" = CASE WHEN ({changed_old}) IS DISTINCT FROM ({changed_new})
                               THEN EXCLUDED."update_ts" ELSE "{t}"."update_ts" END,
            "checked_ts" = EXCLUDED."checked_ts"
    """


HISTORY_SQL = """
    WITH s(id, ranking, popularity, rating, snapshot_date) AS (VALUES %s)
    INSERT INTO title_history (id, snapshot_date, ranking, popularity, rating)
    SELECT s.id, s.snapshot_date, s.ranking, s.popularity, s.rating
    FROM s
    LEFT JOIN LATERAL (
        SELECT h.ranking, h.popularity, h.rating FROM title_history h
        WHERE h.id = s.id ORDER BY h.snapshot_date DESC LIMIT 1
    ) last ON true
    WHERE (last.ranking, last.popularity, last.rating) IS DISTINCT FROM (s.ranking, s.popularity, s.rating)
    ON CONFLICT (id, snapshot_date) DO UPDATE
        SET ranking = EXCLUDED.ranking, popularity = EXCLUDED.popularity, rating = EXCLUDED.rating
"""


def inset_into_db(content_list: list) -> int:
    """Upsert calendar items: a few batched statements per table instead of a SELECT and a write per
    row. Returns the number of titles processed."""
    rows = {}  # id -> (table, values); a repeated id keeps the last one
    for item in content_list:
        try:
            table, values = _to_row(item)
            rows[values[0]] = (table, values)
        except Exception as e:
            log.warning(f"{str(e)}")
    if not rows:
        return 0

    try:
        conn = get_db_connection(system_name="MDL")
        with conn, conn.cursor() as cur:
            ensure_mdl_schema(cur)
            for table in TABLES:
                batch = [values for t, values in rows.values() if t == table]
                if not batch:
                    continue
                move_ids(cur, [v[0] for v in batch], table)
                execute_values(cur, _upsert_sql(table), batch, page_size=500)

            # ranking / popularity / rating over time; a row is added only when one of them changed
            history = [(v[0], v[3], v[5], v[16], ETL_TIME[:10]) for _, v in rows.values()]
            execute_values(cur, HISTORY_SQL, history, template="(%s::int, %s::int, %s::int, %s::numeric, %s::date)")
        conn.close()
        return len(rows)

    except Exception as e:
        log.error(f"{str(e)}", exc_info=True)
        return 0
