"""Find titles whose MDL page is gone among rows not seen on the calendar for a while.

MDL answers a missing title with HTTP 500 (older versions of the site used 404), so 404, 410 and a
500 confirmed by a second request all count as gone.

Checks the least recently checked rows first, at most --limit per table per run, so a big table is
covered over several runs instead of hammering the site. Every page that answers is stamped with
checked_ts; a gone page additionally resets the row to the "gone" placeholder values.

    python mdl_invalid_record_update.py [--limit N] [--pause SECONDS]

Defaults come from MDL_CHECK_BATCH (200 pages per table) and MDL_CHECK_PAUSE (3 s). After a big
backfill, raise them for a catch-up run (e.g. --limit 2000 --pause 2), then leave the defaults.
"""

import argparse
import os
import time
from datetime import datetime
from curl_cffi import requests as cffi_requests
from db_connection import get_db_connection
from mdl_schema import TABLES, UNKNOWN_DATE, ensure_mdl_schema
from mdl_logging import get_logger

log = get_logger()

ETL_TIME = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
STALE_DAYS = 30
BATCH_LIMIT = int(os.getenv("MDL_CHECK_BATCH", "200"))  # pages per table per run
PAUSE_SECONDS = float(os.getenv("MDL_CHECK_PAUSE", "3"))
MAX_CONSECUTIVE_BLOCKED = 5  # stop the run if the site keeps refusing us

GONE_STATUSES = (404, 410, 500)


def fetch_status(scraper, item_id, url, pause):
    """HTTP status of the title's page, None if the request itself failed. A 500 is confirmed once."""
    status = None
    for attempt in (1, 2):
        try:
            status = scraper.get(url, timeout=60).status_code
        except Exception as e:  # timeout / connection reset: inconclusive, keep the rest of the batch
            log.warning(f"id {item_id}: request failed ({e})")
            return None
        if status != 500:
            return status
        if attempt == 1:
            time.sleep(pause)
    return status


def check_table(conn, scraper, table, limit, pause):
    """Check the stalest rows of one table. Returns True if the site kept refusing and the run should stop."""
    with conn, conn.cursor() as cur:
        cur.execute(
            f"""
            SELECT id, url FROM {table}
            WHERE COALESCE(checked_ts, update_ts) < localtimestamp(0) - make_interval(days => %s)
            ORDER BY COALESCE(checked_ts, update_ts) LIMIT %s
            """,
            (STALE_DAYS, limit),
        )
        rows = cur.fetchall()
    log.info(f"{len(rows)} stale records to check for {table} DB")

    checked, gone, blocked = [], [], 0
    for item_id, url in rows:
        status = fetch_status(scraper, item_id, url, pause)
        if status in GONE_STATUSES:
            gone.append(item_id)
            checked.append(item_id)
            blocked = 0
        elif status == 200:
            checked.append(item_id)
            blocked = 0
        else:  # 403 / 5xx: say nothing about the title, try again next run
            blocked += 1
            if blocked >= MAX_CONSECUTIVE_BLOCKED:
                log.error(f"site keeps refusing requests (last status {status}), stopping")
                break
        time.sleep(pause)

    with conn, conn.cursor() as cur:
        if checked:
            cur.execute(f"UPDATE {table} SET checked_ts = %s WHERE id = ANY(%s)", (ETL_TIME, checked))
        if gone:
            cur.execute(
                f"""
                UPDATE {table} SET ranking = NULL, released_at = '{UNKNOWN_DATE}', rating = NULL, update_ts = %s
                WHERE id = ANY(%s)
                """,
                (ETL_TIME, gone),
            )
    log.info(f"{len(checked)} checked, {len(gone)} gone for {table} DB")
    return blocked >= MAX_CONSECUTIVE_BLOCKED


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--limit", type=int, default=BATCH_LIMIT, help="pages to check per table (default %(default)s)")
    parser.add_argument(
        "--pause", type=float, default=PAUSE_SECONDS, help="seconds between pages (default %(default)s)"
    )
    args = parser.parse_args()

    scraper = cffi_requests.Session(impersonate="chrome")
    conn = get_db_connection(system_name="MDL")
    try:
        with conn, conn.cursor() as cur:
            ensure_mdl_schema(cur)
        for table in TABLES:
            try:
                if check_table(conn, scraper, table, args.limit, args.pause):
                    break
            except Exception as e:
                log.error(f"{str(e)}", exc_info=True)
    finally:
        conn.close()
        scraper.close()


if __name__ == "__main__":
    main()
