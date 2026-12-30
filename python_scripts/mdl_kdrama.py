import os

os.environ.setdefault("MDL_LOG_STREAM", "stderr")  # stdout carries the JSON for Node-RED; logs must not mix into it
# pylint: disable=wrong-import-position  # the line above has to run before mdl_logging is imported
import sys
import pandas as pd
from mdl_seasonal_data import get_seasonal_data, add_episode_counts


seasonal = get_seasonal_data()
if not seasonal:
    print("[]")  # no data: empty table/chart instead of a crash
    sys.exit(0)
df = pd.DataFrame(add_episode_counts(seasonal))
# whole numbers (16, not 16.0); blank when unknown
df[["episodes", "ranking"]] = df[["episodes", "ranking"]].astype("Int64")

df["title"] = '<a href="https://mydramalist.com' + df["url"] + '">' + df["title"] + "</a>"
k_df = df[(df["country"] == "South Korea") & (df["type"] != "Movie")].sort_values(by=["ranking"]).reset_index()

print(k_df[["title", "episodes", "ranking", "genres", "rating"]].head(10).to_json(orient="records"))
