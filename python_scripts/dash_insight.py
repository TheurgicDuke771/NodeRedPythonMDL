"""Run one dashboard insight view and print its result as JSON.

    dash_insight.py '{"view": "genre_mix", "country": "China"}'

Node-RED's pythonshell node passes msg.payload as argv[1]. See insights_core.run for the failure behaviour.
"""

import os

os.environ.setdefault("MDL_LOG_STREAM", "stderr")  # stdout carries the JSON for Node-RED; logs must not mix into it
# pylint: disable=wrong-import-position  # the line above has to run before mdl_logging is imported
import json
import sys

import insights_core
import insights_mdl  # pylint: disable=unused-import  # registers its views
import insights_emby  # pylint: disable=unused-import  # registers its views
from mdl_logging import get_logger

log = get_logger()


def main(argv):
    try:
        request = json.loads(argv[1]) if len(argv) > 1 and argv[1].strip() else {}
        if not isinstance(request, dict):
            raise ValueError("request must be a JSON object")
        print(insights_core.run(request))
        return 0
    except ValueError as exc:
        log.error("bad request: %s", exc)
        print("[]")
        return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv))
