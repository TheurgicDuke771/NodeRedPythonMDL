"""Fill in what the calendar page doesn't give: episode count and full synopsis.

It also catches titles MDL has retyped (TV Show -> Drama, Drama -> Movie, ...): the show page's
"Type:" decides the table, and a row sitting in the wrong one is moved.

Dry run by default (prints what it would change). Pass --apply to write.
    python mdl_detail_update.py [--apply] [--limit N] [--pause SECONDS]
"""

import argparse
import re
import time
from datetime import datetime
from html import unescape

from curl_cffi import requests as cffi_requests

from db_connection import get_db_connection
from mdl_psql import TABLES, move_if_reclassified, table_for
from mdl_logging import get_logger

log = get_logger()

ETL_TIME = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

# What the show page calls each type -> record_type stored in the DB.
PAGE_TYPE_TO_RECORD_TYPE = {
    "Drama": "Drama",
    "Special": "Special",
    "Movie": "Movie",
    "TV Program": "TV Show",
    "TV Show": "TV Show",
}

# Rows worth fetching: no episode count (not applicable to movies) or a missing/cut-off synopsis.
NEEDS_DETAIL = """(
    synopsis IS NULL OR synopsis IN ('No synopsis available', 'Remove ads') OR synopsis LIKE '%...'
    {episodes_clause}
)"""


def parse_detail(page: str) -> dict:
    """Pull type, episode count and synopsis from a show page. Missing fields come back as None."""
    page_type = re.search(r'<b class="inline">Type:</b>\s*([^<]+)', page)
    episodes = re.search(r'<b class="inline">Episodes:</b>\s*(\d+)', page)
    synopsis = re.search(r'<div class="show-synopsis">\s*<p>(.*?)<a href="/edit/', page, re.S)
    text = None
    if synopsis:
        text = re.sub(r"<[^>]+>", "", synopsis.group(1))
        text = re.sub(r"[ \t]+", " ", unescape(text)).strip()
    return {
        "page_type": page_type.group(1).strip() if page_type else None,
        "episodes": int(episodes.group(1)) if episodes else None,
        "synopsis": text or None,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--apply", action="store_true", help="write changes (default: dry run)")
    parser.add_argument("--limit", type=int, default=0, help="stop after N pages (0 = all)")
    parser.add_argument("--pause", type=float, default=3.0, help="seconds between page requests")
    args = parser.parse_args()

    mode = "APPLY" if args.apply else "DRY RUN"
    scraper = cffi_requests.Session(impersonate="chrome")
    conn = get_db_connection(system_name="MDL")
    fetched = changed = moved = failed = 0
    try:
        conn.set_session(readonly=not args.apply)
        with conn.cursor() as cur:
            todo = []
            for table in TABLES:
                clause = "" if table == "movie" else "OR episodes IS NULL"
                cur.execute(
                    f"SELECT id, url FROM {table} WHERE {NEEDS_DETAIL.format(episodes_clause=clause)} ORDER BY id DESC"
                )
                todo += [(table, row_id, url) for row_id, url in cur.fetchall()]
            if args.limit:
                todo = todo[: args.limit]
            log.info(f"[{mode}] {len(todo)} rows need details")

            for table, item_id, url in todo:
                conn.commit()  # never sit idle in a transaction while pausing (it would block schema changes)
                time.sleep(args.pause)
                try:
                    response = scraper.get(url, timeout=60)
                    if response.status_code != 200:
                        raise Exception(f"Status {response.status_code}")
                    detail = parse_detail(response.text)
                    fetched += 1

                    cur.execute("SAVEPOINT item")
                    target = table
                    record_type = PAGE_TYPE_TO_RECORD_TYPE.get(detail["page_type"])
                    if record_type and table_for(record_type) != table:
                        target = table_for(record_type)
                        log.info(f"id {item_id}: {table} -> {target} (page says {detail['page_type']})")
                        if args.apply:
                            move_if_reclassified(cur, item_id, target)
                        moved += 1

                    sets, values = [], []
                    if detail["episodes"] is not None and target != "movie":
                        sets.append('"episodes" = %s')
                        values.append(detail["episodes"])
                    if detail["synopsis"]:
                        sets.append('"synopsis" = %s')
                        values.append(detail["synopsis"])
                    if record_type:
                        sets.append('"record_type" = %s')
                        values.append(record_type)
                    if not sets:
                        log.warning(f"id {item_id}: nothing found on {url}")
                        continue
                    log.info(
                        f"id {item_id} ({target}): episodes={detail['episodes']} "
                        f"synopsis={len(detail['synopsis'] or '')} chars"
                    )
                    if args.apply:
                        cur.execute(
                            f'UPDATE {target} SET {", ".join(sets)}, "update_ts" = %s WHERE "id" = %s',
                            (*values, ETL_TIME, item_id),
                        )
                        conn.commit()
                    changed += 1
                except Exception as e:
                    failed += 1
                    log.warning(f"id {item_id} {url}: {e}")
                    if args.apply:
                        conn.rollback()
    finally:
        conn.close()
        scraper.close()
    log.info(f"[{mode}] fetched {fetched}, would change/changed {changed}, retyped {moved}, failed {failed}")


if __name__ == "__main__":
    main()
