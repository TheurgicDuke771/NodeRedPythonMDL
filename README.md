NodeRedPythonMDL
================

MyDramaList tables and charts in Node-RED, backed by Postgres, with Python 3 doing the work.

## About

Node-RED `pythonshell` nodes run the scripts in [`python_scripts/`](./python_scripts). Three `ui-table` nodes show the top 15 South Korean, Chinese and Japanese dramas of the current quarter, a `ui_chart` pie chart shows the country split of the top 100, and Emby playback statistics are charted from a second database. Dramas are sorted by the **Ranking** on MyDramaList.com.

```
MyDramaList episode calendar ──curl_cffi──► mdl_seasonal_data ──┬─► dashboard scripts (JSON to Node-RED)
                                                                └─► mdl_psql ──► Postgres `mdl`: tv / drama / movie / title_history
show pages ──► mdl_detail_update (episodes, full synopsis, type)  ──┘
Emby Playback Reporting plugin ──► emby_report_cron ──► Postgres `embyreporting`: playbackactivity ──► emby_* dashboards
```

MyDramaList sits behind Cloudflare, which no longer lets `cloudscraper` through. Requests use [`curl_cffi`](https://github.com/lexiforest/curl_cffi) with Chrome impersonation instead, at a few dozen requests a day, with caching, retries and back-off so the site is not hammered.

## Scripts

| Script | What it does | Schedule (see `flow.json`) |
|---|---|---|
| `mdl_kdrama.py`, `mdl_cdrama.py`, `mdl_jdrama.py`, `mdl_chart.py` | Print the table / chart JSON for the dashboard from the current calendar. | triggered from the dashboard flow |
| `mdl_psql_current.py` | Upserts the current quarter's calendar into Postgres. | every 6 hours |
| `mdl_psql_history.py [--full]` | Same for past quarters: the last 3 by default, every quarter since 2016 with `--full` (about 45 minutes, one page per minute). | Sundays 09:00 |
| `mdl_invalid_record_update.py [--limit N] [--pause S]` | Checks titles not seen on the calendar for 30+ days (least recently checked first, at most 200 per table per run; defaults from `MDL_CHECK_BATCH` / `MDL_CHECK_PAUSE`). A page that is gone (404, 410, or a confirmed 500, which is what MDL answers) is reset to the "gone" values. | Sundays 15:00 |
| `mdl_detail_update.py [--apply] [--limit N] [--pause S]` | Fills what the calendar lacks: the episode count and the full synopsis, from each show page, and moves titles whose type changed. Dry run unless `--apply`. | manual |
| `mdl_dump_backfill.py DUMP [--apply] [--only mdl\|emby]` | Loads history from an old `pg_dumpall` file (see below). Rolled back unless `--apply`. | one-off |
| `mdl_clean_placeholders.py [--apply]` | One-off: turns the old "not ranked" / "not rated" numbers (`999999`, `99999`, `0`) in existing rows into NULL, and the old unknown release date `2099-12-31` into `9999-12-31`. Dry run unless `--apply`; safe to repeat. Run it once after the NULL code is live. | one-off |
| `emby_report_cron.py [--full]` | Appends new Emby playback rows to Postgres. | daily 02:00 |
| `emby_date.py`, `emby_item_total.py`, `emby_table.py` | JSON for the Emby dashboard. | triggered from the dashboard flow |
| `dash_insight.py '{"view": "movers", ...}'` | One insight view for the dashboard pages below, as JSON. The request is the view name plus its filters. | on page load, hourly, and on every filter change |

Scripts run from `python_scripts/` and read their settings from the environment (`.env`): `PG_USER`, `PG_PASSWORD`, `PG_HOST`, `PG_PORT`, `MDL_DB_NAME`, `EMBY_DB_NAME`, `EMBY_IP`, `EMBY_USER_NAME`, `EMBY_PASSWORD`, `EMBY_USER_ID`.

## Dashboard pages

Besides the original quarter charts and the Emby page, the dashboard has five insight pages. Each card is one view in `dash_insight.py` (code in `insights_mdl.py` / `insights_emby.py`, shared pieces in `insights_core.py`); the Node-RED flow only wires filters to a view and the result to a chart, table or template. Tables sort on any column and have a filter box per column (text, or a minimum for numbers). All pages reload hourly and have a Refresh button.

| Page | Cards |
|---|---|
| MDL Catalogue | genre mix per country, episodes per title, average rating by episode count, titles per year, split by type |
| MDL Movement | biggest movers (ranking, popularity, rating), title history search, recent releases that already rank, titles that peaked and slipped |
| Data Health | time since each title was last checked (plus episode / synopsis gaps), unannounced and upcoming titles |
| Viewing | weekday x hour heatmap, hours per month or week, where you watch, heaviest days and streaks |
| Watched vs MDL | what you watched matched to MyDramaList by name (completion, rating), backlog ranked by genre fit |

Things worth knowing:
- Time watched is play duration minus paused time, as in the older Emby charts. Most Emby plays are music, so the Viewing filters default to TV and movies.
- Emby titles are matched to MDL by name (ignoring case, punctuation, and a trailing year or country tag). Western and differently named shows do not match; the Watched page says how many did.
- `title_history` only gets a row when a value changes, so the movers compare a title's current value with the last value before the chosen period (its first recorded value for "All time"). Unranked titles are NULL, so the movers skip them.
- To try a view from a shell: `python dash_insight.py '{"view": "episodes_hist", "country": "China"}'`. New views are a function with `@view(name, kind)` in `insights_*.py`; failures are logged to stderr and the widget gets an empty result of the right shape.

## Data model

`tv`, `drama` and `movie` have the same columns. A title lives in the table for its MyDramaList type: *Movie* in `movie`, *Drama* and *Special* in `drama`, *TV Show* (the show page calls it *TV Program*) in `tv`. When MDL retypes a title the row **moves** to the new table with its history intact, so a title is never in two tables.

| Column | Meaning |
|---|---|
| `ranking`, `popularity`, `rating` | Latest values; NULL means not ranked / not rated (older data used `999999`, `99999` and `0`; see `mdl_clean_placeholders.py`). |
| `best_ranking`, `best_popularity`, `best_rating` | Best ever seen. |
| `episodes`, `synopsis` | From the show page (`mdl_detail_update.py`). The calendar only has a cut-off synopsis, which never replaces a full one. |
| `insert_ts` | First seen. |
| `update_ts` | Last time the data actually **changed**. |
| `checked_ts` | Last time the title was **seen** on the calendar or verified on its page. |

`title_history(id, snapshot_date, ranking, popularity, rating)` gets a row whenever one of the three values changes, so trends can be charted without copying whole rows. Unranked / unrated values are stored as NULL.

New columns and tables are created automatically on first use (`mdl_schema.py`), so an existing database upgrades itself.

`embyreporting.playbackactivity` is append-only with a unique key on `(datecreated, username, itemid, devicename)`. Each run asks Emby only for rows newer than the latest stored one (a day of overlap), so history survives even if the plugin's own database is reset. `--full` re-pulls everything; repeats are harmless.

## Migrating an existing database

Take a backup first (`pg_dump`). Then, with the stack's `.env` loaded and `PG_HOST` pointing at Postgres:

```sh
cd python_scripts
python mdl_detail_update.py --limit 20              # dry run: parsed episodes / synopses / types
python mdl_detail_update.py --apply                 # one-off fill of the existing rows (about 5 s per row)
python mdl_dump_backfill.py /path/to/dump.sql       # dry run: reports what would be added, then rolls back
python mdl_dump_backfill.py /path/to/dump.sql --apply
python mdl_clean_placeholders.py --apply            # existing rows: old 999999 / 99999 / 0 markers -> NULL, 2099-12-31 -> 9999-12-31 (dry run without --apply)
```

Run `mdl_clean_placeholders.py` right after deploying code that stores NULL for "not ranked" / "not rated": until then the next calendar run turns those rows' markers into NULL one by one, which counts as a change and writes extra history rows.

The backfill inserts titles missing from the live tables, tops up live ones with what the dump knows better (episodes, a full synopsis, older best values, the earlier first-seen time), seeds `title_history`, and adds Emby playback rows. Run it again and nothing changes. Titles it inserts keep the dump's timestamps, so the weekly record correction works through them gradually (200 per table per run by default; for a catch-up run use `python mdl_invalid_record_update.py --limit 2000 --pause 2`, then go back to the defaults).

## Logging

All scripts log through [`mdl_logging.py`](./python_scripts/mdl_logging.py), one line per message in the format the logs always had:

```
2026-12-30 02:00:01 INFO: 1087 records inserted.
```

- Real timestamp per message; levels via `LOG_LEVEL` (default `INFO`).
- Every line is flushed immediately, so nothing is lost if a job is killed.
- Secrets (Emby token, passwords) are scrubbed; multi-line messages and exceptions are folded onto one line (`LOG_LEVEL=DEBUG` adds tracebacks).
- An uncaught exception is logged as `CRITICAL` instead of disappearing into stderr; a failing log destination never crashes a job.
- Output goes to stdout for Node-RED's file nodes. Set `LOG_FILE` for a size-capped rotating file as well (`LOG_MAX_BYTES`, default 5 MB; `LOG_BACKUPS`, default 5). The dashboard scripts log to stderr (`MDL_LOG_STREAM=stderr`) because their stdout is JSON.
- `PG_CONNECT_TIMEOUT` (default 10 s) makes an unreachable database fail fast.

## Tests

```sh
pip install -r requirements.txt -r requirements-dev.txt
docker run -d --name mdl-pytest -e POSTGRES_PASSWORD=t -p 127.0.0.1:55436:5432 postgres:17-alpine
TEST_PG_PORT=55436 pytest tests
```

The suite needs a throwaway Postgres and drops its tables, so never point it at real data. Without a reachable server the database tests are skipped. Nothing touches the network: the site and Emby are faked.

## Running with Docker

The stack in [`docker/`](./docker) runs Node-RED, Postgres 17 and Mosquitto.

```sh
cd docker
cp .env.example .env && chmod 600 .env   # fill in passwords and Emby credentials
docker compose up -d --build
```

- `flow.json` uses container paths (`/data/project/python_scripts/...`, venv `/opt/mdlenv`, logs in `/data/logs`, MQTT host `mqtt`). It no longer works with a bare-metal Node-RED install without changing those paths back.
- Database tables are created by `docker/initdb/` on first start with an empty `pgdata/`; the newer columns and tables are added by the scripts themselves.
- The image installs `requirements.txt` into `/opt/mdlenv`, so rebuild it after the requirements change (`curl_cffi` replaced `cloudscraper`).
- **Editor login.** The Node-RED editor can run arbitrary code (Function/Exec nodes), so it is login-protected by [`docker/settings.js`](./docker/settings.js), which is mounted read-only into the container. Set `NODE_RED_ADMIN_USER` and `NODE_RED_ADMIN_HASH` (a bcrypt hash, in single quotes) in `.env`; make the hash with `docker run --rm -it local/node-red-mdl:latest node-red admin hash-pw`. The container refuses to start if either is missing, so the editor can never come up open by mistake. Anonymous users get no editor or admin-API access. The dashboard at `/ui` is read-only and stays open on the LAN; to gate it too, add `httpNodeAuth` to `settings.js`.
- To run compose from another directory (for example one that symlinks these files and keeps `data/`, `pgdata/` and `logs/` outside the repo), set `PROJECT_DIR` in that directory's `.env` to this repo's path.

## Acknowledgements

- A huge thanks to [this github repo](https://github.com/TheBoringDude/kuryana) (Kuryana) for providing the scraper API of MyDramaList that this project started with. The scripts now read the MyDramaList pages directly, but the idea and the data shape come from there.
- Built on open-source software: [Node-RED](https://nodered.org) with [node-red-dashboard](https://github.com/node-red/node-red-dashboard), [node-red-node-ui-table](https://www.npmjs.com/package/node-red-node-ui-table), [node-red-contrib-pythonshell](https://github.com/namgk/node-red-contrib-pythonshell) and [node-red-contrib-cron-plus](https://github.com/Steve-Mcl/node-red-contrib-cron-plus); [PostgreSQL](https://www.postgresql.org), [Eclipse Mosquitto](https://mosquitto.org); and in Python [curl_cffi](https://github.com/lexiforest/curl_cffi), [pandas](https://pandas.pydata.org), [psycopg2](https://www.psycopg.org), [pytest](https://pytest.org), [pylint](https://pylint.readthedocs.io) and [black](https://black.readthedocs.io).
- Playback data comes from the Playback Reporting plugin for [Emby](https://emby.media).
- If code, data or ideas are ever taken from another open-source project, it is credited here with a link and its licence.

## Screenshots

The quarter page: country split of the top 100, and the top 10 dramas overall and per country.

![Quarter page](./Screenshot.png)

One of the insight pages (MDL Catalogue), with its filters:

![MDL Catalogue page](./Screenshot-insights.png)
