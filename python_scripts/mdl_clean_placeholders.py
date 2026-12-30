"""One-off: store "not ranked" / "not rated" as NULL and an unknown release date as 9999-12-31 in existing rows.

    mdl_clean_placeholders.py            # dry run: counts what would change, rolls back
    mdl_clean_placeholders.py --apply

Older data used 999999 (the old scraper), 99999 (the old dump) or 0 for "not ranked" and 0 for "not rated".
New writes already store NULL (see clean_rank / clean_rating in mdl_schema.py), so run this once after that code is
live. The old unknown release date 2099-12-31 becomes 9999-12-31. Only those columns change: update_ts / checked_ts
are left alone, and a second run changes nothing.
"""

import argparse

from db_connection import get_db_connection
from mdl_logging import get_logger
from mdl_schema import DUMP_UNRANKED, OLD_UNKNOWN_DATE, TABLES, UNKNOWN_DATE, ensure_mdl_schema

log = get_logger()

RANK_COLUMNS = ("ranking", "best_ranking", "popularity", "best_popularity")
RATING_COLUMNS = ("rating", "best_rating")
MARKERS = ", ".join(str(m) for m in DUMP_UNRANKED)


def clean(cur) -> dict:
    """Returns {"table.column": rows changed}."""
    changed = {}
    for table in TABLES:
        for column in RANK_COLUMNS:
            cur.execute(f"UPDATE {table} SET {column} = NULL WHERE {column} IN ({MARKERS}) OR {column} <= 0")
            changed[f"{table}.{column}"] = cur.rowcount
        for column in RATING_COLUMNS:
            cur.execute(f"UPDATE {table} SET {column} = NULL WHERE {column} <= 0")
            changed[f"{table}.{column}"] = cur.rowcount
        cur.execute(f"UPDATE {table} SET released_at = %s WHERE released_at = %s", (UNKNOWN_DATE, OLD_UNKNOWN_DATE))
        changed[f"{table}.released_at"] = cur.rowcount
    for column in ("ranking", "popularity"):
        cur.execute(f"UPDATE title_history SET {column} = NULL WHERE {column} IN ({MARKERS}) OR {column} <= 0")
        changed[f"title_history.{column}"] = cur.rowcount
    cur.execute("UPDATE title_history SET rating = NULL WHERE rating <= 0")
    changed["title_history.rating"] = cur.rowcount
    return changed


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--apply", action="store_true", help="commit the changes (default: dry run)")
    args = parser.parse_args()

    conn = get_db_connection(system_name="MDL")
    try:
        with conn.cursor() as cur:
            ensure_mdl_schema(cur)  # title_history must exist
            changed = clean(cur)
        for name, rows in changed.items():
            if rows:
                log.info(f"{name}: {rows} rows changed")
        log.info(f"{sum(changed.values())} values in total")
        if args.apply:
            conn.commit()
        else:
            conn.rollback()
        log.info("committed" if args.apply else "rolled back (dry run, use --apply)")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
