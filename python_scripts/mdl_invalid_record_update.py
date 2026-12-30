"""Find titles whose MDL page is gone among rows not seen on the calendar for a while.

MDL answers a missing title with HTTP 500 (older versions of the site used 404), so both count as
gone; a 500 is asked twice first, in case it was a hiccup.

Checks the least recently checked rows first, at most BATCH_LIMIT per table per run, so a big table
is covered over several runs instead of hammering the site. Every page that answers is stamped with
checked_ts; a 404 additionally resets the row to the "gone" placeholder values.
"""
import time
from datetime import datetime
from curl_cffi import requests as cffi_requests
from db_connection import get_db_connection
from mdl_schema import TABLES, ensure_mdl_schema
from mdl_logging import get_logger

log = get_logger()


ETL_TIME = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
STALE_DAYS = 30
BATCH_LIMIT = 200  # pages per table per run
PAUSE_SECONDS = 3
MAX_CONSECUTIVE_BLOCKED = 5  # stop the run if the site keeps refusing us

GONE_STATUSES = (404, 410, 500)


def fetch_status(scraper, item_id, url):
    """HTTP status of the title's page, None if the request itself failed. A 500 is confirmed once."""
    for attempt in (1, 2):
        try:
            status = scraper.get(url, timeout=60).status_code
        except Exception as e:  # timeout / connection reset: inconclusive, keep the rest of the batch
            log.warning(f"id {item_id}: request failed ({e})")
            return None
        if status != 500:
            return status
        if attempt == 1:
            time.sleep(PAUSE_SECONDS)
    return status


scraper = cffi_requests.Session(impersonate="chrome")
conn = get_db_connection(system_name="MDL")
try:
    with conn, conn.cursor() as cur:
        ensure_mdl_schema(cur)

    blocked = 0
    for table in TABLES:
        try:
            with conn, conn.cursor() as cur:
                cur.execute(
                    f"""
                    SELECT id, url FROM {table}
                    WHERE COALESCE(checked_ts, update_ts) < localtimestamp(0) - make_interval(days => %s)
                    ORDER BY COALESCE(checked_ts, update_ts) LIMIT %s
                    """,
                    (STALE_DAYS, BATCH_LIMIT),
                )
                rows = cur.fetchall()
            log.info(f"{len(rows)} stale records to check for {table} DB")

            checked, gone = [], []
            for item_id, url in rows:
                status = fetch_status(scraper, item_id, url)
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
                time.sleep(PAUSE_SECONDS)

            with conn, conn.cursor() as cur:
                if checked:
                    cur.execute(f"UPDATE {table} SET checked_ts = %s WHERE id = ANY(%s)", (ETL_TIME, checked))
                if gone:
                    cur.execute(
                        f"""
                        UPDATE {table} SET ranking = 999999, released_at = '2099-12-31', rating = 0, update_ts = %s
                        WHERE id = ANY(%s)
                        """,
                        (ETL_TIME, gone),
                    )
            log.info(f"{len(checked)} checked, {len(gone)} gone for {table} DB")
            if blocked >= MAX_CONSECUTIVE_BLOCKED:
                break
        except Exception as e:
            log.error(f"{str(e)}", exc_info=True)
finally:
    conn.close()
    scraper.close()
