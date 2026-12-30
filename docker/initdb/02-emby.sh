#!/bin/sh
# Runs once, on first start with an empty pgdata/.
# Creates the Emby reporting DB and the table filled by python_scripts/emby_report_cron.py
# (columns = Emby Playback Reporting plugin's PlaybackActivity, lower-cased; UserId is returned as UserName because of ReplaceUserId=True).
set -e
psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "CREATE DATABASE \"$EMBY_DB_NAME\";"
psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$EMBY_DB_NAME" <<'SQL'
CREATE TABLE IF NOT EXISTS playbackactivity (
    datecreated    timestamp,
    username       text,
    itemid         bigint,
    itemtype       text,
    itemname       text,
    playbackmethod text,
    clientname     text,
    devicename     text,
    playduration   integer,
    pauseduration  integer,
    remoteaddress  text
);
SQL
