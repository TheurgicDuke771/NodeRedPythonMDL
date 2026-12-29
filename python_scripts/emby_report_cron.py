"""Copy the Emby Playback Reporting plugin's history into Postgres, adding only what is new.

The table is never truncated, so history survives even if the plugin's own database is reset or
trimmed. The first run (empty table) or --full pulls everything; later runs ask Emby only for rows
newer than the latest stored one (minus a day of overlap), and the unique key
(datecreated, username, itemid, devicename) makes repeats harmless.
"""
import os
import re
import sys
import json
from datetime import datetime, timedelta
import requests
from psycopg2.extras import execute_values
from dotenv import load_dotenv
from db_connection import get_db_connection


load_dotenv()

OVERLAP = timedelta(days=1)
TIMEOUT = 60
COLUMNS = (
    "datecreated", "username", "itemid", "itemtype", "itemname", "playbackmethod",
    "clientname", "devicename", "playduration", "pauseduration", "remoteaddress",
)
KEY = ("datecreated", "username", "itemid", "devicename")
# The plugin returns UserId as UserName because of ReplaceUserId=True; same order as COLUMNS.
SELECT = (
    "SELECT DateCreated, UserId, ItemId, ItemType, ItemName, PlaybackMethod, "
    "ClientName, DeviceName, PlayDuration, PauseDuration, RemoteAddress FROM PlaybackActivity"
)

print(datetime.now(), " [LOG]:")
full = "--full" in sys.argv
emby_ip = os.getenv("EMBY_IP")
conn = None
try:
    conn = get_db_connection(system_name="EMBY")
    print("\tConnected to DB EmbyReporting")
    with conn, conn.cursor() as cur:
        cur.execute(f"CREATE UNIQUE INDEX IF NOT EXISTS playbackactivity_uq ON playbackactivity ({', '.join(KEY)})")
        cur.execute("SELECT max(datecreated) FROM playbackactivity")
        latest = cur.fetchone()[0]

    query_string = SELECT
    if latest and not full:
        since = (latest - OVERLAP).strftime("%Y-%m-%d %H:%M:%S")
        query_string += f" WHERE DateCreated > '{since}'"
        print(f"\tAsking Emby for rows after {since}")
    else:
        print("\tAsking Emby for the full history")

    headers = {
        "Authorization": f'''Emby UserId="{os.getenv('EMBY_USER_ID')}",Client="Python", Device="Raspberry Pi 4B", DeviceId="xxx", Version="3.9"''',
        "Content-Type": "application/json",
    }
    payload = json.dumps({"Username": os.getenv("EMBY_USER_NAME"), "pw": os.getenv("EMBY_PASSWORD")})
    auth_response = requests.post(f"{emby_ip}/Users/AuthenticateByName", headers=headers, data=payload, timeout=TIMEOUT)
    auth_response.raise_for_status()
    token = auth_response.json()["AccessToken"]

    # params= keeps the token and the SQL properly URL-encoded
    query_response = requests.post(
        f"{emby_ip}/emby/user_usage_stats/submit_custom_query",
        params={"X-Emby-Token": token, "CustomQueryString": query_string, "ReplaceUserId": "True"},
        timeout=TIMEOUT,
    )
    query_response.raise_for_status()
    qry_result = query_response.json()["results"]

    if len(qry_result) == 0:
        print("\tNo new records")
    else:
        if any(len(rec) != len(COLUMNS) for rec in qry_result):
            raise Exception("Data missing in record")
        insert_query = (
            f"INSERT INTO playbackactivity ({', '.join(COLUMNS)}) VALUES %s "
            f"ON CONFLICT ({', '.join(KEY)}) DO NOTHING RETURNING 1"
        )
        with conn, conn.cursor() as cur:
            added = execute_values(cur, insert_query, qry_result, page_size=1000, fetch=True)
        print(f"\t{len(qry_result)} records received, {len(added)} new records inserted into PlaybackActivity.")

except Exception as e:
    # requests errors include the URL, which carries the Emby token; keep secrets out of the log.
    message = re.sub(r"X-Emby-Token=[^&\s'\"]+", "X-Emby-Token=***", str(e))
    print("\t", message.replace(os.getenv("EMBY_PASSWORD") or "\0", "***"))

finally:
    if conn is not None:
        conn.close()
