"""Dashboard insight views built from Emby playback history, and the ones that join it with MDL.

Time watched is play duration minus paused time, the same measure the existing Emby charts use.
"""

import re
from collections import defaultdict
from datetime import date, timedelta

from insights_core import (
    UNRANKED,
    chart,
    choice,
    col,
    dict_rows,
    filters,
    integer,
    norm_title,
    ranked,
    split_genres,
    table,
    titles_sql,
    view,
    where,
)

ACTIVE_MINUTES = "GREATEST(playduration - pauseduration, 0) / 60.0"
TYPE_GROUPS = {
    "TV & Movies": ("Episode", "Movie", "Video"),
    "Music": ("Audio",),
    "Live TV": ("TvChannel",),
    "All": None,
}
RANGES = {"3 months": 3, "12 months": 12, "24 months": 24, "All time": None}
EPISODE_NAME = re.compile(r"^(.*?)\s+-\s+s\d+e\d+\b", re.IGNORECASE)
DAYS = ("Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun")


def emby_filters(params, default_group="TV & Movies"):
    """WHERE fragments + args for the type group / user / time range dropdowns."""
    sql, args = [], []
    types = TYPE_GROUPS[choice(params, "group", tuple(TYPE_GROUPS), default_group)]
    if types:
        sql.append("itemtype = ANY(%s)")
        args.append(list(types))
    user = params.get("user", "All")
    if user not in (None, "", "All"):
        sql.append("username = %s")
        args.append(str(user)[:80])
    months = RANGES[choice(params, "range", tuple(RANGES), "All time")]
    if months:
        sql.append("datecreated >= current_date - make_interval(months => %s)")
        args.append(months)
    return sql, args


def series_name(item_type, item_name):
    """'Show - s01e04 - Episode title' -> 'Show'; movies and videos keep their name."""
    if item_type == "Episode":
        match = EPISODE_NAME.match(item_name or "")
        if match:
            return match.group(1).strip()
    return item_name or "(unknown)"


@view("emby_options", "object")
def emby_options(ctx, params):  # pylint: disable=unused-argument
    cur = ctx.cursor("EMBY")
    cur.execute("SELECT DISTINCT username FROM playbackactivity WHERE username IS NOT NULL ORDER BY username")
    return {"users": ["All"] + [r[0] for r in cur.fetchall()]}


# ---- viewing habits --------------------------------------------------------------------------------------------


@view("watch_heatmap", "object")
def watch_heatmap(ctx, params):
    """Minutes watched by weekday and hour of day."""
    sql, args = emby_filters(params)
    cur = ctx.cursor("EMBY")
    cur.execute(
        f"""SELECT extract(isodow FROM datecreated)::int - 1, extract(hour FROM datecreated)::int, sum({ACTIVE_MINUTES})
            FROM playbackactivity{where(sql)} GROUP BY 1, 2""",
        args,
    )
    matrix = [[0.0] * 24 for _ in DAYS]
    for day, hour, minutes in cur.fetchall():
        matrix[day][hour] = round(float(minutes or 0) / 60, 2)
    total = round(sum(sum(r) for r in matrix), 1)
    peak = max((v, DAYS[d], h) for d, r in enumerate(matrix) for h, v in enumerate(r))
    message = f"{total} hours in total." + (
        f" Busiest slot: {peak[1]} {peak[2]:02d}:00 ({peak[0]} h)." if total else ""
    )
    return {
        "rows": list(DAYS),
        "cols": list(range(24)),
        "matrix": matrix,
        "max": peak[0],
        "unit": "hours",
        "message": message,
    }


@view("watch_hours", "chart")
def watch_hours(ctx, params):
    """Hours watched per month or week, optionally split by user / device / type (top 5 + Other)."""
    sql, args = emby_filters(params)
    grain = choice(params, "grain", ("Month", "Week"), "Month")
    split = choice(params, "split", ("None", "User", "Device", "Type"), "None")
    column = {"None": "'Hours'", "User": "username", "Device": "devicename", "Type": "itemtype"}[split]
    bucket = "date_trunc('month', datecreated)" if grain == "Month" else "date_trunc('week', datecreated)"
    cur = ctx.cursor("EMBY")
    cur.execute(
        f"""SELECT {bucket}::date, coalesce({column}, '(unknown)'), sum({ACTIVE_MINUTES}) / 60.0
            FROM playbackactivity{where(sql)} GROUP BY 1, 2 ORDER BY 1""",
        args,
    )
    found = cur.fetchall()
    if not found:
        return chart(["Hours"], [], [[]])
    first, last = found[0][0], found[-1][0]
    labels_dates, day = [], first
    while day <= last:
        labels_dates.append(day)
        day = date(day.year + (day.month == 12), day.month % 12 + 1, 1) if grain == "Month" else day + timedelta(days=7)
    totals = defaultdict(float)
    for _, name, hours in found:
        totals[name] += float(hours)
    keep = [n for n, _ in sorted(totals.items(), key=lambda kv: -kv[1])[:5]]
    series = keep + (["Other"] if len(totals) > len(keep) else [])
    grid = {name: defaultdict(float) for name in series}
    for stamp, name, hours in found:
        grid[name if name in keep else "Other"][stamp] += float(hours)
    fmt = "%Y-%m" if grain == "Month" else "%Y-%m-%d"
    return chart(
        series, [d.strftime(fmt) for d in labels_dates], [[round(grid[n][d], 1) for d in labels_dates] for n in series]
    )


@view("device_split", "chart")
def device_split(ctx, params):
    sql, args = emby_filters(params)
    by = choice(params, "by", ("Device", "Client", "Type"), "Device")
    column = {"Device": "devicename", "Client": "clientname", "Type": "itemtype"}[by]
    cur = ctx.cursor("EMBY")
    cur.execute(
        f"""SELECT coalesce({column}, '(unknown)'), sum({ACTIVE_MINUTES}) / 60.0 FROM playbackactivity{where(sql)}
            GROUP BY 1 ORDER BY 2 DESC""",
        args,
    )
    found = [(name, float(h)) for name, h in cur.fetchall() if h]
    top, rest = found[:8], sum(h for _, h in found[8:])
    if rest:
        top.append(("Other", rest))
    return chart(["Hours"], [n for n, _ in top], [[round(h, 1) for _, h in top]])


def streaks(days, today):
    """(longest run of consecutive days, its first day, run that is still going) for a sorted list of dates."""
    best_run, run, run_start, best_start = 0, 0, None, None
    for i, day in enumerate(days):
        if i and day - days[i - 1] == timedelta(days=1):
            run += 1
        else:
            run, run_start = 1, day
        if run > best_run:
            best_run, best_start = run, run_start
    current, day_set = 0, set(days)
    cursor_day = today if today in day_set else today - timedelta(days=1)
    while cursor_day in day_set:
        current += 1
        cursor_day -= timedelta(days=1)
    return best_run, best_start, current


@view("binge", "object")
def binge(ctx, params):
    """The heaviest viewing days and the longest run of consecutive days with something watched."""
    sql, args = emby_filters(params)
    cur = ctx.cursor("EMBY")
    cur.execute(
        f"SELECT datecreated::date, itemtype, itemname, {ACTIVE_MINUTES} FROM playbackactivity{where(sql)}", args
    )
    minutes_by_day, titles_by_day = defaultdict(float), defaultdict(lambda: defaultdict(float))
    for day, item_type, name, minutes in cur.fetchall():
        minutes_by_day[day] += float(minutes)
        titles_by_day[day][series_name(item_type, name)] += float(minutes)
    days = sorted(d for d, m in minutes_by_day.items() if m > 0)
    best_run, best_start, current = streaks(days, date.today())
    top_days = sorted(days, key=lambda d: -minutes_by_day[d])[:25]
    rows = []
    for day in top_days:
        per_title = titles_by_day[day]
        rows.append(
            {
                "date": day,
                "hours": round(minutes_by_day[day] / 60, 2),
                "titles": len(per_title),
                "most_watched": max(per_title, key=per_title.get),
            }
        )
    total_hours = sum(minutes_by_day[d] for d in days) / 60
    stats = {
        "active_days": len(days),
        "avg_hours_per_active_day": round(total_hours / len(days), 2) if days else 0,
        "longest_streak_days": best_run,
        "longest_streak_start": best_start,
        "current_streak_days": current,
    }
    message = (
        f"{len(days)} active days, {stats['avg_hours_per_active_day']} h on an average one. "
        f"Longest streak {best_run} day(s)"
        + (f" from {best_start}" if best_start else "")
        + f"; current streak {current}."
    )
    return {
        "table": table(
            [
                col("date", "Date", 120),
                col("hours", "Hours", 90, num=True),
                col("titles", "Titles", 90, num=True),
                col("most_watched", "Most watched", 380),
            ],
            rows,
        ),
        "stats": stats,
        "message": message,
    }


# ---- Emby joined with MDL --------------------------------------------------------------------------------------


def mdl_lookup(ctx):
    """normalised title -> best MDL row (best ranked first, then highest rated)."""
    cur = ctx.cursor("MDL")
    cur.execute(f"SELECT id, title, episodes, rating, country, url, genres, ranking, record_type FROM {titles_sql()}")
    best = {}
    for row in dict_rows(cur):
        key = norm_title(row["title"])
        if not key:
            continue
        rank = (row["ranking"] if row["ranking"] not in (None, 0) else UNRANKED, -(float(row["rating"] or 0)))
        if key not in best or rank < best[key][0]:
            best[key] = (rank, row)
    return {key: row for key, (_, row) in best.items()}


def watched_titles(ctx, params):
    """One entry per series / movie played, with its MDL match (or None)."""
    sql, args = emby_filters(dict(params, group="TV & Movies"))
    cur = ctx.cursor("EMBY")
    cur.execute(
        f"SELECT itemtype, itemname, itemid, datecreated, {ACTIVE_MINUTES} FROM playbackactivity{where(sql)}", args
    )
    entries = {}
    for item_type, name, item_id, stamp, minutes in cur.fetchall():
        entry = entries.setdefault(
            series_name(item_type, name),
            {
                "name": series_name(item_type, name),
                "type": item_type,
                "minutes": 0.0,
                "plays": 0,
                "ids": set(),
                "first": stamp,
                "last": stamp,
            },
        )
        entry["minutes"] += float(minutes)
        entry["plays"] += 1
        entry["ids"].add(item_id)
        entry["first"], entry["last"] = min(entry["first"], stamp), max(entry["last"], stamp)
    lookup = mdl_lookup(ctx)
    for entry in entries.values():
        entry["mdl"] = lookup.get(norm_title(entry["name"]))
        entry["hours"] = round(entry["minutes"] / 60, 2)
        entry["episodes_watched"] = len(entry["ids"]) if entry["type"] == "Episode" else None
        mdl = entry["mdl"]
        total = mdl["episodes"] if mdl else None
        if mdl and entry["type"] != "Episode":
            entry["completion"] = 100.0
        elif mdl and total:
            entry["completion"] = round(min(100.0, 100.0 * len(entry["ids"]) / total), 1)
        else:
            entry["completion"] = None
    return list(entries.values())


@view("top_watched", "object")
def top_watched(ctx, params):
    entries = sorted(watched_titles(ctx, params), key=lambda e: -e["minutes"])
    rows = []
    for e in entries[:300]:
        mdl = e["mdl"]
        rows.append(
            {
                "name": e["name"],
                "hours": e["hours"],
                "episodes_watched": e["episodes_watched"],
                "plays": e["plays"],
                "first_played": e["first"].date(),
                "last_played": e["last"].date(),
                "days_span": (e["last"].date() - e["first"].date()).days + 1,
                "mdl_title": mdl["title"] if mdl else None,
                "mdl_url": mdl["url"] if mdl else None,
                "country": mdl["country"] if mdl else None,
                "mdl_episodes": (mdl["episodes"] or None) if mdl else None,
                "completion": e["completion"],
                "rating": float(mdl["rating"]) if mdl and mdl["rating"] else None,
            }
        )
    matched = sum(1 for e in entries if e["mdl"])
    columns = [
        col("name", "Watched", 250),
        col("hours", "Hours", 80, num=True),
        col("episodes_watched", "Eps seen", 90, num=True),
        col("completion", "Done %", 90, num=True),
        col("days_span", "Days", 80, num=True),
        col("mdl_title", "On MDL", 240, link="mdl_url"),
        col("rating", "MDL rating", 100, num=True),
    ]
    return {
        "table": table(columns, rows),
        "message": f"{matched} of {len(entries)} watched titles matched an MDL title by name "
        "(Western and unusually named shows usually do not).",
    }


@view("backlog", "table")
def backlog(ctx, params):
    """Unwatched, well-rated, short titles, ranked by how much of your viewing is in their genres."""
    watched = watched_titles(ctx, params)
    seen = {norm_title(e["name"]) for e in watched}
    hours_by_genre, total_hours = defaultdict(float), 0.0
    for e in watched:
        if e["mdl"]:
            total_hours += e["hours"]
            for genre in set(split_genres(e["mdl"]["genres"])):
                hours_by_genre[genre] += e["hours"]
    share = {g: h / total_hours for g, h in hours_by_genre.items()} if total_hours else {}
    sql, args = filters(params)
    genre = str(params.get("genre", "Any"))[:40]
    if genre not in ("", "Any"):
        sql.append("genres ILIKE %s")
        args.append(f"%{genre}%")
    max_eps = integer(params, "max_episodes", 16, 1, 200)
    min_rating = integer(params, "min_rating_x10", 80, 0, 100) / 10
    cur = ctx.cursor("MDL")
    cur.execute(
        f"""SELECT title, url, country, record_type, episodes, rating, ranking, genres, released_at
            FROM {titles_sql()}
            {where(sql + ['rating >= %s', 'episodes BETWEEN 1 AND %s', 'released_at <= current_date',
                          'ranking <> %s'])}
            ORDER BY ranking LIMIT 4000""",
        args + [min_rating, max_eps, UNRANKED],
    )
    rows = []
    for r in dict_rows(cur):
        if norm_title(r["title"]) in seen:
            continue
        genres = split_genres(r["genres"])
        fit = round(100 * sum(share.get(g, 0) for g in genres) / len(genres), 1) if genres and share else None
        rows.append(dict(r, rating=float(r["rating"]), ranking=ranked(r["ranking"]), fit=fit))
    rows.sort(key=lambda r: (-(r["fit"] or 0), r["ranking"] or UNRANKED))
    columns = [
        col("title", "Title", 260, link="url"),
        col("country", "Country", 110),
        col("episodes", "Eps", 70, num=True),
        col("rating", "Rating", 80, num=True),
        col("fit", "Fit %", 80, num=True),
        col("genres", "Genres", 260),
    ]
    return table(columns, rows[:500])
