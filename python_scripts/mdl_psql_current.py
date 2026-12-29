from mdl_psql import inset_into_db
from mdl_seasonal_data import get_seasonal_data
from mdl_logging import get_logger

log = get_logger()


try:
    mdl_list = get_seasonal_data()
    if len(mdl_list) > 0:
        rec_count = inset_into_db(mdl_list)
        log.info(f"{rec_count} records inserted.")
    else:
        log.info("No records to insert")
except Exception as e:
    log.error(str(e), exc_info=True)
