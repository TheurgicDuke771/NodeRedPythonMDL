-- Runs once, on first start with an empty pgdata/.
-- The MDL database (POSTGRES_DB) is created by the image.
-- Columns derived from python_scripts/mdl_psql.py.
CREATE TABLE IF NOT EXISTS drama (
    id              integer PRIMARY KEY,
    title           text,
    episodes        integer,
    ranking         integer,
    best_ranking    integer,
    popularity      integer,
    best_popularity integer,
    country         text,
    content_type    text,
    record_type     text,
    synopsis        text,
    released_at     date,
    url             text,
    genres          text,
    thumbnail       text,
    cover           text,
    rating          numeric(4,2),
    best_rating     numeric(4,2),
    insert_ts       timestamp,
    update_ts       timestamp
);
CREATE TABLE IF NOT EXISTS tv    (LIKE drama INCLUDING ALL);
CREATE TABLE IF NOT EXISTS movie (LIKE drama INCLUDING ALL);
