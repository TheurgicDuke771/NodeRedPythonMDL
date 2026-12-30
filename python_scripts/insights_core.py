"""Shared pieces of the dashboard insight views.

A view is a function `fn(ctx, params) -> payload` registered with `@view(name, kind)`. dash_insight.py runs one
by name and prints the payload as JSON for Node-RED. Params come from the dashboard filters and are validated
here, never pasted into SQL (values are always bound parameters; table names come from a fixed tuple).
"""

import json
import re
from datetime import date, datetime
from decimal import Decimal

from db_connection import get_db_connection
from mdl_logging import get_logger
from mdl_schema import TABLES, UNRANKED

log = get_logger()

VIEWS = {}  # name -> (kind, function)
EMPTY = {"table": {"columns": [], "rows": []}, "chart": [], "object": {}}

MDL_SITE = "https://mydramalist.com"
COUNTRIES = ("South Korea", "China", "Japan", "Thailand", "Taiwan", "Hong Kong", "Philippines")


def view(name, kind):
    """Register a view. kind: 'table' ({columns, rows}), 'chart' (ui_chart payload) or 'object' (anything)."""

    def register(fn):
        VIEWS[name] = (kind, fn)
        return fn

    return register


class Context:
    """Lazy database connections for one run (the MDL and Emby databases are separate)."""

    def __init__(self):
        self._conns = {}

    def cursor(self, system):
        if system not in self._conns:
            self._conns[system] = get_db_connection(system)
        return self._conns[system].cursor()

    def close(self):
        for conn in self._conns.values():
            conn.close()
        self._conns = {}


# ---- parameters ------------------------------------------------------------------------------------------------


def choice(params, key, allowed, default):
    value = params.get(key, default)
    return value if value in allowed else default


def integer(params, key, default, low, high):
    try:
        value = int(float(params.get(key, default)))
    except (TypeError, ValueError):
        return default
    return max(low, min(high, value))


def text(params, key, limit=80):
    return str(params.get(key) or "").strip()[:limit]


# ---- MDL SQL pieces ------------------------------------------------------------------------------------------


def titles_sql(
    columns="id, title, episodes, ranking, best_ranking, popularity, best_popularity, country, "
    "record_type, released_at, url, genres, rating, best_rating, insert_ts, checked_ts",
    alias="titles",
):
    """tv + drama + movie as one relation (the three tables have identical columns)."""
    parts = [f"SELECT '{table}' AS tbl, {columns} FROM {table}" for table in TABLES]
    return "(" + " UNION ALL ".join(parts) + f") AS {alias}"


def filters(params, country_key="country", kind_key="kind"):
    """WHERE fragments for the usual country / kind dropdowns. Returns (list of sql, list of args)."""
    sql, args = [], []
    country = params.get(country_key, "All")
    if country in COUNTRIES:
        sql.append("country = %s")
        args.append(country)
    kind = params.get(kind_key, "Series")
    if kind == "Series":
        sql.append("record_type <> 'Movie'")
    elif kind in ("Drama", "TV Show", "Movie", "Special"):
        sql.append("record_type = %s")
        args.append(kind)
    return sql, args


def where(parts):
    return (" WHERE " + " AND ".join(parts)) if parts else ""


def split_genres(genres):
    """'Romance, Drama' / 'Music,Documentary' -> ['Romance', 'Drama'] (the 'Default' placeholder is dropped)."""
    return [g.strip() for g in re.split(r"\s*,\s*", genres or "") if g.strip() and g.strip() != "Default"]


def norm_title(name):
    """Loose key for matching a title across Emby and MDL: lower-case letters/digits only, no '(2022)' / '(KR)'."""
    name = re.sub(r"\s*\((?:\d{4}|[A-Za-z]{2,3})\)\s*$", "", name or "")
    return re.sub(r"[^a-z0-9]", "", name.lower())


def ranked(value):
    return None if value in (None, UNRANKED, 0) else value


# ---- output shapes -------------------------------------------------------------------------------------------


def chart(series, labels, data):
    """ui_chart payload: series = names, data = one list per series, labels = x categories."""
    return [{"series": list(series), "data": [list(d) for d in data], "labels": list(labels)}]


def table(columns, rows):
    """columns: dicts with field, title and optional width, num (numeric: number filter + sorter), link (url field)."""
    return {"columns": columns, "rows": rows}


def col(field, title, width=None, num=False, link=None):
    out = {"field": field, "title": title}
    if width:
        out["width"] = width
    if num:
        out["num"] = True
    if link:
        out["link"] = link
    return out


def title_row(row, **extra):
    """Common title cells; `url` is the MDL path used by the link column."""
    out = {"title": row["title"], "url": row["url"]}
    out.update(extra)
    return out


def dict_rows(cur):
    names = [d[0] for d in cur.description]
    return [dict(zip(names, row)) for row in cur.fetchall()]


def to_json(payload):
    def default(obj):
        if isinstance(obj, Decimal):
            return float(obj)
        if isinstance(obj, (date, datetime)):
            return obj.isoformat()
        raise TypeError(f"{type(obj).__name__} is not JSON serialisable")

    return json.dumps(payload, default=default, separators=(",", ":"))


def run(request):
    """Run the view a request names; returns the JSON text to print. A failing view logs and returns an empty result
    of its kind, so a widget never receives invalid JSON. Unknown view names raise ValueError."""
    name = request.get("view")
    if name not in VIEWS:
        raise ValueError(f"unknown view {name!r}")
    kind, fn = VIEWS[name]
    ctx = Context()
    try:
        return to_json(fn(ctx, request))
    except Exception:
        log.error("view %s failed", name, exc_info=True)
        return to_json(EMPTY[kind])
    finally:
        ctx.close()
