import time
from datetime import datetime
from curl_cffi import requests as cffi_requests
from mdl_psql import inset_into_db
from mdl_seasonal_data import get_seasonal_data


START_YEAR = 2016
PAUSE_SECONDS = 60  # between calendar pages; the site rate-limits bursts (44 pages ~ 45 min)

now = datetime.now()
current_year = now.year
current_quarter = ((now.month - 1) // 3) + 1
ETL_TIME = now.strftime("%Y-%m-%d %H:%M:%S")

mdl_list = []
scraper = cffi_requests.Session(impersonate="chrome")
try:
    for year in range(START_YEAR, current_year + 1):
        last_quarter = current_quarter if year == current_year else 4
        for quarter in range(1, last_quarter + 1):
            items = get_seasonal_data(year, quarter, scraper=scraper)
            print(f"{ETL_TIME} INFO: Q{quarter} {year}: {len(items)} shows")
            mdl_list.extend(items)
            time.sleep(PAUSE_SECONDS)
finally:
    scraper.close()

if len(mdl_list) > 0:
    rec_count = inset_into_db(mdl_list)
    print(f"{ETL_TIME} INFO: {rec_count} records inserted.")
else:
    print(f"{ETL_TIME} INFO: No records to insert")
