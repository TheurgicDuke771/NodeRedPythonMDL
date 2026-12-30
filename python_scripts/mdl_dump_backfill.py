"""Backfill history from an old pg_dumpall file (the MyDramaList and EmbyReporting databases).

MDL: titles missing from the live tables are inserted (into the table for their type); titles already
there keep their live values and only gain what the dump knows better (episodes, a full synopsis,
older best_* values, the earlier insert_ts). Ranking / popularity / rating snapshots from the dump,
including its *_bkp tables, seed title_history.
Emby: playback rows are added with ON CONFLICT DO NOTHING on (datecreated, username, itemid, devicename).

Everything runs in one transaction per database. Without --apply it is rolled back after printing
what would change.
    python mdl_dump_backfill.py DUMPFILE [--apply] [--only mdl|emby]
"""

import argparse
import io
import re

from db_connection import get_db_connection
from mdl_schema import COLUMNS, DUMP_UNRANKED, TABLES, ensure_mdl_schema
from mdl_logging import get_logger

log = get_logger()

COPY_RE = re.compile(r"^COPY public\.(\w+) \((.*?)\) FROM stdin;$")

MDL_STAGES = ("tv", "drama", "movie", "tv_bkp", "drama_bkp", "movie_bkp")
EMBY_STAGES = ("playbackactivity", "playbackactivity_bkp_20221113")
EMBY_COLS = (
    "datecreated",
    "username",
    "itemid",
    "itemtype",
    "itemname",
    "playbackmethod",
    "clientname",
    "devicename",
    "playduration",
    "pauseduration",
    "remoteaddress",
)
EMBY_KEY = ("datecreated", "username", "itemid", "devicename")


def read_copy_blocks(path: str, wanted: set) -> dict:
    """{table: (columns, tab-separated text)} for the COPY blocks of the wanted tables."""
    blocks, current, buf = {}, None, None
    with open(path, encoding="utf8") as f:
        for line in f:
            if current is None:
                match = COPY_RE.match(line.rstrip("\n"))
                if match and match.group(1) in wanted:
                    current, buf = match.group(1), io.StringIO()
                    blocks[current] = ([c.strip() for c in match.group(2).split(",")], buf)
            elif line.startswith("\\."):
                current = None
            else:
                buf.write(line)
    return {name: (cols, buf.getvalue()) for name, (cols, buf) in blocks.items()}


def stage(cur, name: str, columns: list, text: str) -> None:
    """Load a dump block into an all-text temp table (casts happen in SQL, so one odd value can't abort COPY)."""
    cols = ", ".join(f'"{c}" text' for c in columns)
    cur.execute(f'CREATE TEMP TABLE "stg_{name}" ({cols}) ON COMMIT DROP')
    quoted = ", ".join(f'"{c}"' for c in columns)
    cur.copy_expert(f'COPY "stg_{name}" ({quoted}) FROM STDIN', io.StringIO(text))


def cut_off(alias: str) -> str:
    return (
        f"({alias}.synopsis IS NULL OR {alias}.synopsis IN ('No synopsis available', 'Remove ads') "
        f"OR {alias}.synopsis LIKE '%...')"
    )


def rank_or_null(column: str) -> str:
    """SQL for a dump column holding a rank: the dump's 'not ranked' markers become NULL."""
    markers = ", ".join(str(m) for m in DUMP_UNRANKED)
    return f"CASE WHEN {column}::int IN ({markers}) THEN NULL ELSE {column}::int END"


def rating_or_null(column: str) -> str:
    """SQL for a dump column holding a rating: 0 ('not rated') becomes NULL."""
    return f"NULLIF({column}::numeric(4,2), 0)"


def backfill_mdl(path: str, apply: bool) -> None:
    blocks = read_copy_blocks(path, set(MDL_STAGES))
    missing = [t for t in MDL_STAGES if t not in blocks]
    if missing:
        raise Exception(f"dump has no data for: {', '.join(missing)}")

    conn = get_db_connection(system_name="MDL")
    try:
        with conn.cursor() as cur:
            ensure_mdl_schema(cur)
            for name in MDL_STAGES:
                stage(cur, name, *blocks[name])

            # One candidate per id: the newest dump row, preferring the one whose type matches its table.
            main_selects = []
            for src in TABLES:
                rtype = "record_type"
                main_selects.append(f"""
                    SELECT '{src}' AS src, id::int AS id, title, NULLIF(episodes, '\\N')::int AS episodes,
                           {rank_or_null('ranking')} AS ranking, {rank_or_null('best_ranking')} AS best_ranking,
                           {rank_or_null('popularity')} AS popularity,
                           {rank_or_null('best_popularity')} AS best_popularity,
                           country, content_type, {rtype} AS record_type, synopsis, released_at::date AS released_at,
                           url, genres, thumbnail, cover, {rating_or_null('rating')} AS rating,
                           {rating_or_null('best_rating')} AS best_rating, insert_ts::timestamp AS insert_ts,
                           update_ts::timestamp AS update_ts
                    FROM stg_{src}""")
            cur.execute(f"""
                CREATE TEMP TABLE cand ON COMMIT DROP AS
                SELECT DISTINCT ON (id) *,
                    CASE WHEN record_type = 'Movie' THEN 'movie'
                         WHEN record_type IN ('Drama', 'Special') THEN 'drama'
                         WHEN record_type = 'TV Show' THEN 'tv' ELSE src END AS target
                FROM ({' UNION ALL '.join(main_selects)}) m
                ORDER BY id, update_ts DESC NULLS LAST, (src = CASE WHEN record_type = 'Movie' THEN 'movie'
                    WHEN record_type IN ('Drama', 'Special') THEN 'drama' ELSE 'tv' END) DESC
            """)
            cur.execute("SELECT count(*) FROM cand")
            log.info(f"dump holds {cur.fetchone()[0]} distinct titles")
            cur.execute(
                "SELECT count(*) FROM (SELECT id FROM stg_tv UNION ALL SELECT id FROM stg_drama "
                "UNION ALL SELECT id FROM stg_movie) x"
            )
            raw = cur.fetchone()[0]
            cur.execute("SELECT count(*) FROM cand")
            log.info(f"{raw - cur.fetchone()[0]} dump rows were the same title filed under two types (newest kept)")

            live_ids = " UNION ALL ".join(f"SELECT id FROM {t}" for t in TABLES)
            cur.execute(f"CREATE TEMP TABLE live_ids ON COMMIT DROP AS {live_ids}")

            # 1) titles already live: keep live values, add what the dump knows better
            updated = 0
            for t in TABLES:
                cur.execute(f"""
                    UPDATE {t} l SET
                        episodes = COALESCE(l.episodes, c.episodes),
                        best_ranking = LEAST(l.best_ranking, c.best_ranking),
                        best_popularity = LEAST(l.best_popularity, c.best_popularity),
                        best_rating = GREATEST(l.best_rating, c.best_rating),
                        insert_ts = LEAST(l.insert_ts, c.insert_ts),
                        synopsis = CASE WHEN {cut_off('l')} AND NOT {cut_off('c')} THEN c.synopsis ELSE l.synopsis END
                    FROM cand c WHERE l.id = c.id
                """)
                updated += cur.rowcount
            log.info(f"{updated} titles already live were topped up from the dump")

            # 2) titles not live yet: insert into the table for their type; the dump's timestamps are kept,
            #    so they count as "not seen lately" until the calendar or the record check sees them again
            inserted = 0
            cols = ", ".join(f'"{c}"' for c in COLUMNS)
            for t in TABLES:
                cur.execute(f"""
                    INSERT INTO {t} ({cols})
                    SELECT c.id, c.title, c.episodes, c.ranking, c.best_ranking, c.popularity, c.best_popularity,
                           c.country, c.content_type, c.record_type, c.synopsis, c.released_at, c.url, c.genres,
                           c.thumbnail, c.cover, c.rating, c.best_rating, c.insert_ts, c.update_ts, c.update_ts
                    FROM cand c WHERE c.target = '{t}' AND c.id NOT IN (SELECT id FROM live_ids)
                    ON CONFLICT (id) DO NOTHING
                """)
                log.info(f"{cur.rowcount} titles inserted into {t}")
                inserted += cur.rowcount

            # 3) ranking / popularity / rating snapshots -> title_history, skipping repeats of the previous value
            snaps = " UNION ALL ".join(
                f"SELECT id::int AS id, update_ts::timestamp::date AS snapshot_date, "
                f"{rank_or_null('ranking')} AS ranking, {rank_or_null('popularity')} AS popularity, "
                f"{rating_or_null('rating')} AS rating FROM stg_{s} WHERE update_ts <> '\\N'"
                for s in MDL_STAGES
            )
            cur.execute(f"""
                WITH snaps AS (SELECT DISTINCT ON (id, snapshot_date) * FROM ({snaps}) a
                               ORDER BY id, snapshot_date),
                     ordered AS (SELECT *, LAG(ranking) OVER w AS pr, LAG(popularity) OVER w AS pp, LAG(rating) OVER w AS pt
                                 FROM snaps WINDOW w AS (PARTITION BY id ORDER BY snapshot_date))
                INSERT INTO title_history (id, snapshot_date, ranking, popularity, rating)
                SELECT id, snapshot_date, ranking, popularity, rating FROM ordered
                WHERE (ranking, popularity, rating) IS DISTINCT FROM (pr, pp, pt)
                  AND NOT (ranking IS NULL AND popularity IS NULL AND rating IS NULL)
                ON CONFLICT (id, snapshot_date) DO NOTHING
            """)
            log.info(f"{cur.rowcount} history snapshots added")
        if apply:
            conn.commit()
        else:
            conn.rollback()
        log.info(f"MDL {'committed' if apply else 'rolled back (dry run)'}")
    finally:
        conn.close()


def backfill_emby(path: str, apply: bool) -> None:
    blocks = read_copy_blocks(path, set(EMBY_STAGES))
    conn = get_db_connection(system_name="EMBY")
    try:
        with conn.cursor() as cur:
            cur.execute(
                f"CREATE UNIQUE INDEX IF NOT EXISTS playbackactivity_uq ON playbackactivity ({', '.join(EMBY_KEY)})"
            )
            total = 0
            for name in EMBY_STAGES:
                if name not in blocks:
                    log.warning(f"dump has no data for {name}")
                    continue
                stage(cur, name, *blocks[name])
                cur.execute(f"""
                    INSERT INTO playbackactivity ({', '.join(EMBY_COLS)})
                    SELECT datecreated::timestamp, username, NULLIF(itemid, '\\N')::bigint, itemtype, itemname,
                           playbackmethod, clientname, devicename, NULLIF(playduration, '\\N')::int,
                           NULLIF(pauseduration, '\\N')::int, NULLIF(remoteaddress, '\\N')
                    FROM stg_{name} ORDER BY datecreated
                    ON CONFLICT ({', '.join(EMBY_KEY)}) DO NOTHING
                """)
                log.info(f"{cur.rowcount} of {len(blocks[name][1].splitlines())} rows from {name} added")
                total += cur.rowcount
        if apply:
            conn.commit()
        else:
            conn.rollback()
        log.info(f"Emby {'committed' if apply else 'rolled back (dry run)'}")
    finally:
        conn.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("dump", help="path to the pg_dumpall file")
    parser.add_argument("--apply", action="store_true", help="commit (default: roll back after reporting)")
    parser.add_argument("--only", choices=("mdl", "emby"), help="backfill just one database")
    args = parser.parse_args()
    if args.only != "emby":
        backfill_mdl(args.dump, args.apply)
    if args.only != "mdl":
        backfill_emby(args.dump, args.apply)


if __name__ == "__main__":
    main()
