import os

os.environ.setdefault("MDL_LOG_STREAM", "stderr")  # stdout carries the JSON for Node-RED; logs must not mix into it
# pylint: disable=wrong-import-position  # the line above has to run before mdl_logging is imported
import sys
import json
import pandas as pd
from mdl_seasonal_data import get_seasonal_data


seasonal = get_seasonal_data()
if not seasonal:
    print("[]")  # no data: empty table/chart instead of a crash
    sys.exit(0)
df = pd.DataFrame(seasonal)

top_hundred = df[df["type"] != "Movie"].sort_values(by=["ranking"]).head(100).reset_index()
title_count = top_hundred[["title", "country"]].groupby(["country"]).count().reset_index()

chart = [
    {"series": ["No Of Dramas"], "data": [title_count["title"].to_list()], "labels": title_count["country"].to_list()}
]

print(json.dumps(chart))
