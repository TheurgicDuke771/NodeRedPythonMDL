import os

os.environ.setdefault("MDL_LOG_STREAM", "stderr")  # stdout carries the JSON for Node-RED; logs must not mix into it
# pylint: disable=wrong-import-position  # the line above has to run before mdl_logging is imported
import pandas as pd
from db_connection import get_db_connection
from mdl_logging import get_logger

log = get_logger()


conn = cur = None
try:
    conn = get_db_connection(system_name="EMBY")

    cur = conn.cursor()
    fetch_query = """
    SELECT to_char("datecreated", 'DD HH12:MI AM') AS "date", "itemname", "devicename" 
    FROM playbackactivity ORDER BY "datecreated" DESC LIMIT 15;
    """
    cur.execute(fetch_query)
    rows = cur.fetchall()
    df = pd.DataFrame(rows, columns=["date", "itemname", "devicename"])
    print(df.to_json(orient="records"))

except Exception as e:
    log.error(str(e), exc_info=True)
    print("[]")  # keep stdout valid JSON for the dashboard

finally:
    if cur is not None:
        cur.close()
    if conn is not None:
        conn.close()
