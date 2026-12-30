"""Dashboard insight views built from the MDL tables (tv / drama / movie) and title_history."""

from datetime import date, datetime, timezone

from insights_core import (
    UNRANKED,
    chart,
    choice,
    col,
    dict_rows,
    filters,
    integer,
    ranked,
    split_genres,
    table,
    text,
    titles_sql,
    view,
    where,
    COUNTRIES,
)

EPISODE_BUCKETS = (  # (label, low, high) inclusive
    ("1-4", 1, 4),
    ("5-8", 5, 8),
    ("9-12", 9, 12),
    ("13-16", 13, 16),
    ("17-20", 17, 20),
    ("21-30", 21, 30),
    ("31-50", 31, 50),
    ("51+", 51, 10**6),
)
BUCKET_CASE = (
    "CASE "
    + " ".join(f"WHEN episodes BETWEEN {low} AND {high} THEN '{label}'" for label, low, high in EPISODE_BUCKETS)
    + " END"
)
BUCKET_LABELS = [label for label, _, _ in EPISODE_BUCKETS]
DEFAULT_COUNTRIES = ("South Korea", "China", "Japan")


# ---- catalogue -------------------------------------------------------------------------------------------------


@view("genre_mix", "chart")
def genre_mix(ctx, params):
    """Share of each country's top-N ranked titles that carry a genre (a title has up to three).

    Korea, China and Japan side by side, or just the one country picked in the dashboard's country filter."""
    top = integer(params, "top", 500, 1, 5000)
    kind_sql, args = filters({"kind": params.get("kind", "Series")})  # the country filter is handled below
    country = params.get("country")
    countries = [country] if country in COUNTRIES else list(DEFAULT_COUNTRIES)
    cur = ctx.cursor("MDL")
    cur.execute(
        f"""SELECT country, genres FROM (
                SELECT country, genres, row_number() OVER (PARTITION BY country ORDER BY ranking) AS pos
                FROM {titles_sql()}
                {where(kind_sql + ["ranking <> %s", "country = ANY(%s)"])}
            ) ranked_titles WHERE pos <= %s""",
        args + [UNRANKED, countries, top],
    )
    per_country, totals = {c: {} for c in countries}, {c: 0 for c in countries}
    for country, genres in cur.fetchall():
        totals[country] += 1
        for genre in split_genres(genres):
            per_country[country][genre] = per_country[country].get(genre, 0) + 1
    overall = {}
    for counts in per_country.values():
        for genre, n in counts.items():
            overall[genre] = overall.get(genre, 0) + n
    labels = [g for g, _ in sorted(overall.items(), key=lambda kv: -kv[1])[:12]]
    data = [
        [round(100.0 * per_country[c].get(g, 0) / totals[c], 1) if totals[c] else 0 for g in labels] for c in countries
    ]
    return chart(countries, labels, data)


@view("episodes_hist", "chart")
def episodes_hist(ctx, params):
    sql, args = filters(params)
    cur = ctx.cursor("MDL")
    cur.execute(
        f"SELECT {BUCKET_CASE} AS b, count(*) FROM {titles_sql()}{where(sql + ['episodes > 0'])} GROUP BY b", args
    )
    counts = dict(cur.fetchall())
    return chart(["Titles"], BUCKET_LABELS, [[counts.get(label, 0) for label in BUCKET_LABELS]])


@view("rating_by_length", "chart")
def rating_by_length(ctx, params):
    """Average MDL rating per episode-count bucket (only titles that are rated)."""
    sql, args = filters(params)
    cur = ctx.cursor("MDL")
    cur.execute(
        f"""SELECT {BUCKET_CASE} AS b, round(avg(rating), 2), count(*)
            FROM {titles_sql()}{where(sql + ['episodes > 0', 'rating > 0'])} GROUP BY b""",
        args,
    )
    found = {b: (float(avg), n) for b, avg, n in cur.fetchall()}
    labels = [f"{label} eps (n={found[label][1]})" if label in found else f"{label} eps" for label in BUCKET_LABELS]
    return chart(["Average rating"], labels, [[found.get(label, (0, 0))[0] for label in BUCKET_LABELS]])


@view("year_trend", "chart")
def year_trend(ctx, params):
    """Titles released per year. The 2099 date MDL uses for 'unknown' is excluded."""
    sql, args = filters(params)
    cur = ctx.cursor("MDL")
    cur.execute(
        f"""SELECT extract(year FROM released_at)::int AS y, count(*)
            FROM {titles_sql()}{where(sql + ["extract(year FROM released_at) BETWEEN 2000 AND %s"])}
            GROUP BY y ORDER BY y""",
        args + [date.today().year + 1],
    )
    rows = cur.fetchall()
    return chart(["Titles released"], [str(y) for y, _ in rows], [[n for _, n in rows]])


@view("type_mix", "chart")
def type_mix(ctx, params):  # pylint: disable=unused-argument
    cur = ctx.cursor("MDL")
    cur.execute(f"SELECT record_type, count(*) FROM {titles_sql()} GROUP BY record_type ORDER BY 2 DESC")
    rows = cur.fetchall()
    return chart(["Titles"], [t for t, _ in rows], [[n for _, n in rows]])


# ---- data health -----------------------------------------------------------------------------------------------


def fmt_ts(value):
    return value.strftime("%Y-%m-%d %H:%M") if value else None


AGE_BUCKETS = ("Today", "2-7 days", "8-30 days", "31-90 days", "Older", "Never checked")


@view("freshness", "object")
def freshness(ctx, params):  # pylint: disable=unused-argument
    """How recently each table's rows were seen/verified (checked_ts), plus gaps in the detail data."""
    cur = ctx.cursor("MDL")
    series, data, summary = [], [], []
    for tbl in ("tv", "drama", "movie"):
        cur.execute(f"""SELECT count(*),
                   count(*) FILTER (WHERE checked_ts >= now() - interval '1 day'),
                   count(*) FILTER (WHERE checked_ts < now() - interval '1 day' AND checked_ts >= now() - interval '7 days'),
                   count(*) FILTER (WHERE checked_ts < now() - interval '7 days' AND checked_ts >= now() - interval '30 days'),
                   count(*) FILTER (WHERE checked_ts < now() - interval '30 days' AND checked_ts >= now() - interval '90 days'),
                   count(*) FILTER (WHERE checked_ts < now() - interval '90 days'),
                   count(*) FILTER (WHERE checked_ts IS NULL),
                   count(*) FILTER (WHERE episodes IS NULL), count(*) FILTER (WHERE episodes = 0),
                   count(*) FILTER (WHERE synopsis IS NULL OR synopsis = 'No synopsis available' OR synopsis LIKE '%%...'),
                   max(checked_ts), max(update_ts)
                FROM {tbl}""")
        total, *buckets, never, no_eps, zero_eps, bad_syn, last_checked, last_update = cur.fetchone()
        series.append(tbl)
        data.append(buckets + [never])
        summary.append(
            {
                "table": tbl,
                "rows": total,
                "no_episode_count": no_eps,
                "zero_episodes": zero_eps,
                "missing_synopsis": bad_syn,
                "last_checked": last_checked,
                "last_changed": last_update,
            }
        )
    columns = [
        col("table", "Table", 90),
        col("rows", "Rows", 90, num=True),
        col("no_episode_count", "No ep. count", 120, num=True),
        col("zero_episodes", "0 eps", 100, num=True),
        col("missing_synopsis", "No synopsis", 120, num=True),
        col("last_checked", "Last checked", 160),
    ]
    return {"chart": chart(series, AGE_BUCKETS, data), "summary": table(columns, summary)}


@view("unannounced", "table")
def unannounced(ctx, params):
    """Titles whose episode count MDL has not announced (0) and/or that are not released yet."""
    mode = choice(params, "mode", ("No episode count", "Upcoming", "Both"), "Both")
    sql, args = filters(params)
    cond = {
        "No episode count": "episodes = 0",
        "Upcoming": "released_at > current_date AND released_at < '2090-01-01'",
        "Both": "(episodes = 0 OR (released_at > current_date AND released_at < '2090-01-01'))",
    }[mode]
    cur = ctx.cursor("MDL")
    cur.execute(
        f"""SELECT title, url, country, record_type, episodes, released_at, ranking, popularity, rating
            FROM {titles_sql()}{where(sql + [cond])} ORDER BY released_at NULLS LAST, title LIMIT 1000""",
        args,
    )
    rows = [
        dict(
            r,
            ranking=ranked(r["ranking"]),
            popularity=ranked(r["popularity"]),
            rating=float(r["rating"]) if r["rating"] else None,
        )
        for r in dict_rows(cur)
    ]
    return table(
        [
            col("title", "Title", 280, link="url"),
            col("country", "Country", 120),
            col("record_type", "Type", 90),
            col("episodes", "Episodes", 100, num=True),
            col("released_at", "Release date", 120),
            col("rating", "Rating", 90, num=True),
        ],
        rows,
    )


# ---- movement over time ----------------------------------------------------------------------------------------

# title_history written from the old dump uses 99999 for "not ranked"; the live tables use 999999.
HISTORY_UNRANKED = (99999, UNRANKED, 0)
METRICS = {  # name -> (title_history column, lower_is_better)
    "Ranking": ("ranking", True),
    "Popularity": ("popularity", True),
    "Rating": ("rating", False),
}
WINDOWS = {"7 days": 7, "30 days": 30, "90 days": 90, "1 year": 365, "All time": None}


@view("movers", "table")
def movers(ctx, params):
    """Biggest changes in ranking / popularity / rating, from title_history.

    The history only gets a row when a value changes, so 'latest' is a title's current value and the baseline is
    the last value from before the window (or its first recorded value for 'All time')."""
    metric = choice(params, "metric", tuple(METRICS), "Ranking")
    column, lower_better = METRICS[metric]
    window = WINDOWS[choice(params, "window", tuple(WINDOWS), "All time")]
    direction = choice(params, "direction", ("Improved", "Declined"), "Improved")
    sql, args = filters(params)
    cutoff = "current_date - %s" if window else "date '0001-01-01'"
    cutoff_args = [window] if window else []
    delta = "(b.v - l.v)" if lower_better else "(l.v - b.v)"
    order = "DESC" if direction == "Improved" else "ASC"
    cur = ctx.cursor("MDL")
    cur.execute(movers_sql(column, delta, cutoff, sql, order), cutoff_args * 2 + args + cutoff_args)
    rows = [
        dict(r, before=float(r["before"]), after=float(r["after"]), change=round(float(r["change"]), 2))
        for r in dict_rows(cur)
    ]
    return table(
        [
            col("title", "Title", 260, link="url"),
            col("country", "Country", 110),
            col("before", "Before", 120, num=True),
            col("after", "Now", 110, num=True),
            col("change", "Change" if direction == "Improved" else "Decline", 120, num=True),
        ],
        rows,
    )


def movers_sql(column, delta, cutoff, filter_sql, order):
    """Placeholders: the cutoff twice (baseline pick), then the filters' args, then the cutoff once (WHERE)."""
    titles = titles_sql("id, title, url, country, record_type", alias="t")
    return f"""WITH h AS (SELECT id, snapshot_date d, {column} v FROM title_history
              WHERE {column} IS NOT NULL AND {column} NOT IN {HISTORY_UNRANKED}),
        l AS (SELECT DISTINCT ON (id) id, d, v FROM h ORDER BY id, d DESC),
        b AS (SELECT DISTINCT ON (h.id) h.id, h.d, h.v FROM h JOIN l ON l.id = h.id WHERE h.d < l.d
              ORDER BY h.id, (h.d < {cutoff}) DESC, CASE WHEN h.d < {cutoff} THEN h.d END DESC, h.d ASC)
        SELECT t.title, t.url, t.country, t.record_type, b.v AS before, l.v AS after, {delta} AS change,
               b.d AS before_date, l.d AS after_date
        FROM l JOIN b ON b.id = l.id JOIN {titles} ON t.id = l.id
        {where(filter_sql + [f"l.d >= {cutoff}", f"{delta} <> 0"])}
        ORDER BY change {order} LIMIT 500"""


def to_ms(day):
    """A date as UTC milliseconds, the x value ui_chart line charts expect."""
    return int(datetime(day.year, day.month, day.day, tzinfo=timezone.utc).timestamp() * 1000)


@view("title_trend", "object")
def title_trend(ctx, params):
    """Ranking / popularity / rating over time for the best match of a title search."""
    query = text(params, "query")
    empty = {"found": False, "message": "Type a title and press Enter.", "ranking": [], "popularity": [], "rating": []}
    if len(query) < 2:
        return empty
    cur = ctx.cursor("MDL")
    like = "%" + query.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"
    cur.execute(
        f"""SELECT id, title, country, record_type, ranking, popularity, rating FROM {titles_sql()}
            WHERE title ILIKE %s
            ORDER BY (lower(title) = lower(%s)) DESC, (ranking = %s), ranking LIMIT 8""",
        (like, query, UNRANKED),
    )
    matches = dict_rows(cur)
    if not matches:
        return dict(empty, message=f"No title matches '{query}'.")
    best = matches[0]
    cur.execute(
        "SELECT snapshot_date, ranking, popularity, rating FROM title_history WHERE id = %s ORDER BY snapshot_date",
        (best["id"],),
    )
    history = cur.fetchall()
    points = {"ranking": [], "popularity": [], "rating": []}
    for day, rk, pop, rating in history:
        stamp = to_ms(day)
        for key, value in (("ranking", rk), ("popularity", pop), ("rating", rating)):
            if value is not None and value not in HISTORY_UNRANKED:
                points[key].append({"x": stamp, "y": float(value)})
    now_ms = to_ms(date.today())
    for key, line in points.items():  # the current value closes each line
        current = ranked(best[key]) if key != "rating" else (float(best[key]) if best[key] else None)
        if current is not None and (not line or line[-1]["x"] < now_ms):
            line.append({"x": now_ms, "y": float(current)})
    others = [m["title"] + f" ({m['country']}, {m['record_type']})" for m in matches[1:]]
    note = f"{best['title']} ({best['country']}, {best['record_type']}): {len(history)} recorded change(s)." + (
        f" Other matches: {'; '.join(others)}" if others else ""
    )
    out = {"found": True, "message": note}
    for key, label in (
        ("ranking", "Ranking (lower is better)"),
        ("popularity", "Popularity (lower is better)"),
        ("rating", "Rating"),
    ):
        out[key] = [{"series": [label], "data": [points[key]], "labels": [""]}]
    return out


@view("rising", "table")
def rising(ctx, params):
    """Recent releases that already rank well."""
    days = integer(params, "days", 180, 7, 1095)
    top = integer(params, "top", 500, 10, 10000)
    sql, args = filters(params)
    cur = ctx.cursor("MDL")
    cur.execute(
        f"""SELECT title, url, country, record_type, episodes, released_at, ranking, popularity, rating,
                   (current_date - released_at) AS age_days
            FROM {titles_sql()}
            {where(sql + ['released_at BETWEEN current_date - %s AND current_date', 'ranking <> %s', 'ranking <= %s'])}
            ORDER BY ranking LIMIT 500""",
        args + [days, UNRANKED, top],
    )
    rows = [
        dict(r, popularity=ranked(r["popularity"]), rating=float(r["rating"]) if r["rating"] else None)
        for r in dict_rows(cur)
    ]
    return table(
        [
            col("title", "Title", 260, link="url"),
            col("country", "Country", 110),
            col("episodes", "Episodes", 100, num=True),
            col("released_at", "Released", 110),
            col("ranking", "Ranking", 100, num=True),
            col("rating", "Rating", 90, num=True),
        ],
        rows,
    )


@view("peak_vs_now", "table")
def peak_vs_now(ctx, params):
    """Titles that peaked high and have slipped since."""
    peak = integer(params, "peak", 500, 10, 10000)
    slip = integer(params, "min_slip", 100, 0, 100000)
    sql, args = filters(params)
    cur = ctx.cursor("MDL")
    cur.execute(
        f"""SELECT title, url, country, record_type, best_ranking, ranking, (ranking - best_ranking) AS slip,
                   best_rating, rating, released_at
            FROM {titles_sql()}
            {where(sql + ['best_ranking IS NOT NULL', 'best_ranking <> %s', 'best_ranking <= %s', 'ranking <> %s',
                          'ranking - best_ranking >= %s'])}
            ORDER BY slip DESC LIMIT 500""",
        args + [UNRANKED, peak, UNRANKED, slip],
    )
    rows = [
        dict(
            r,
            best_rating=float(r["best_rating"]) if r["best_rating"] else None,
            rating=float(r["rating"]) if r["rating"] else None,
        )
        for r in dict_rows(cur)
    ]
    return table(
        [
            col("title", "Title", 260, link="url"),
            col("country", "Country", 110),
            col("best_ranking", "Peak", 120, num=True),
            col("ranking", "Now", 120, num=True),
            col("slip", "Places lost", 110, num=True),
            col("rating", "Rating", 110, num=True),
        ],
        rows,
    )
