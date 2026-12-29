import os
import json
from datetime import datetime
import requests
from psycopg2.extras import execute_values
from dotenv import load_dotenv
from db_connection import get_db_connection


load_dotenv()

print(datetime.now(), " [LOG]:")
emby_ip = os.getenv("EMBY_IP")

auth_url = f"{emby_ip}/Users/AuthenticateByName"
payload = json.dumps({"Username": os.getenv("EMBY_USER_NAME"), "pw": os.getenv("EMBY_PASSWORD")})
headers = {
    "Authorization": f'''Emby UserId="{os.getenv('EMBY_USER_ID')}",Client="Python", Device="Raspberry Pi 4B", DeviceId="xxx", Version="3.9"''',
    "Content-Type": "application/json",
}
auth_response = requests.request("POST", auth_url, headers=headers, data=payload)

token = auth_response.json()["AccessToken"]
query_string = (
    "SELECT DateCreated, UserId, ItemId, ItemType, ItemName, PlaybackMethod, "
    "ClientName, DeviceName, PlayDuration, PauseDuration, RemoteAddress FROM PlaybackActivity"
)
query_url = f"{emby_ip}/emby/user_usage_stats/submit_custom_query?X-Emby-Token={token}&CustomQueryString={query_string}&ReplaceUserId=True"

query_response = requests.request("POST", query_url)
resp = query_response.json()
qry_result = resp["results"]

# Fixed target columns, in the same order as the SELECT above. The plugin
# returns UserId as UserName because of ReplaceUserId=True.
insert_cols = (
    "datecreated", "username", "itemid", "itemtype", "itemname", "playbackmethod",
    "clientname", "devicename", "playduration", "pauseduration", "remoteaddress",
)
insert_query = f"INSERT INTO playbackactivity ({', '.join(insert_cols)}) VALUES %s"

conn = None
try:
    if len(qry_result) == 0:
        raise Exception("No records present")
    if any(len(rec) != len(insert_cols) for rec in qry_result):
        raise Exception("Data missing in record")

    conn = get_db_connection(system_name="EMBY")
    print("\tConnected to DB EmbyReporting")

    # One transaction: if the insert fails, the truncate is rolled back too.
    with conn, conn.cursor() as cur:
        cur.execute("TRUNCATE TABLE playbackactivity;")
        execute_values(cur, insert_query, qry_result)
    print(f"\t{len(qry_result)} records inserted into PlaybackActivity.")

except Exception as e:
    print("\t", str(e))

finally:
    if conn is not None:
        conn.close()
