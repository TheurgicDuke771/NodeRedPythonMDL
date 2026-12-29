"""Refresh the calendar for past quarters.

By default only the last RECENT_QUARTERS quarters (older ones barely change, and each page costs
a minute of rate-limit pause). Pass --full to walk every quarter since START_YEAR (about 45 min).
Each quarter is stored as soon as it is fetched, oldest first, so a failure keeps what was done and
the newest data wins for titles that span quarters.
"""
import argparse
import time
from datetime import datetime
from curl_cffi import requests as cffi_requests
from mdl_psql import inset_into_db
from mdl_seasonal_data import get_seasonal_data


START_YEAR = 2016
RECENT_QUARTERS = 3
PAUSE_SECONDS = 60  # between calendar pages; the site rate-limits bursts

now = datetime.now()
ETL_TIME = now.strftime("%Y-%m-%d %H:%M:%S")


def quarters(full: bool) -> list:
    current = (now.year, ((now.month - 1) // 3) + 1)
    every = [(y, q) for y in range(START_YEAR, current[0] + 1) for q in range(1, 5) if (y, q) <= current]
    return every if full else every[-RECENT_QUARTERS:]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--full", action="store_true", help=f"every quarter since {START_YEAR}")
    args = parser.parse_args()

    todo = quarters(args.full)
    scraper = cffi_requests.Session(impersonate="chrome")
    total = 0
    try:
        for i, (year, quarter) in enumerate(todo):
            items = get_seasonal_data(year, quarter, scraper=scraper)
            stored = inset_into_db(items) if items else 0
            total += stored
            print(f"{ETL_TIME} INFO: Q{quarter} {year}: {len(items)} shows, {stored} stored")
            if i < len(todo) - 1:
                time.sleep(PAUSE_SECONDS)
    finally:
        scraper.close()
    print(f"{ETL_TIME} INFO: {total} records stored over {len(todo)} quarters.")


if __name__ == "__main__":
    main()
