import fcntl
import json
import os
import re
import tempfile
import time
from datetime import datetime
from html import unescape
from curl_cffi import requests as cffi_requests
from mdl_logging import get_logger
from mdl_schema import UNKNOWN_DATE

log = get_logger()


BASE_URL = "https://mydramalist.com"

# "Korean Drama" on the calendar card -> the country names the old API returned.
NATIONALITY_TO_COUNTRY = {
    "Korean": "South Korea",
    "Chinese": "China",
    "Japanese": "Japan",
    "Taiwanese": "Taiwan",
    "Thai": "Thailand",
    "Filipino": "Philippines",
    "Hong Kong": "Hong Kong",
    "Singaporean": "Singapore",
}
CACHE_DIR = os.path.join(tempfile.gettempdir(), "mdl_calendar_cache")
CACHE_MAX_AGE = 30 * 60  # seconds; the dashboard scripts all run at once and share one fetch
RETRY_DELAYS = (15, 45)  # seconds to wait before retrying a 403 / failed fetch
FAILURE_BACKOFF = 5 * 60  # after a failed fetch, don't try the site again for this long
STALE_MAX_AGE = 24 * 60 * 60  # on failure, serve cached data up to this old

TYPE_SUFFIXES = ("TV Show", "Drama", "Movie", "Special")

SECTION_RE = re.compile(r'<h2 class="p-b m-t">\s*([^<]+?)\s*</h2>')
CARD_START = '<div class="el-card episode-card">'


def _find(pattern: str, text: str, default=None):
    match = re.search(pattern, text, re.S)
    return unescape(match.group(1).strip()) if match else default


def _parse_rank(label: str, card: str):
    value = _find(rf'<div class="{label}">\s*<div class="stats-num">.*?#(\d+)', card)
    return int(value) if value else None  # not ranked


def _parse_date(text: str) -> str:
    # Full dates ("October 1, 2026"), month only ("Nov 2026") or year only ("2027");
    # partial dates are taken as the first day of the month or year.
    for fmt in ("%B %d, %Y", "%b %d, %Y", "%B %Y", "%b %Y", "%Y"):
        try:
            return datetime.strptime(text, fmt).strftime("%Y-%m-%d")
        except (TypeError, ValueError):
            pass
    return UNKNOWN_DATE


def _parse_card(card: str, section: str) -> dict:
    url = _find(r'<div class="title">\s*<a href="([^"]+)"', card, "")
    item_id = _find(r'data-id="(\d+)"', card) or _find(r"^/(\d+)-", url)
    cover = _find(
        r'<img class="img-responsive[^"]*" (?:data-)?src="([^"]+)"', card, "https://i.mydramalist.com/_4c.jpg"
    )

    content_type = _find(r'<div class="content-type">([^<]+)</div>', card, "")
    nationality = content_type
    for suffix in TYPE_SUFFIXES:
        if content_type.endswith(" " + suffix):
            nationality = content_type[: -len(suffix) - 1]
            break

    rating = _find(r'<span class="p-l-xs score">([\d.]+)</span>', card)
    genres = [unescape(g) for g in re.findall(r'<div class="genre">([^<]+)</div>', card)]

    return {
        "id": int(item_id) if item_id else None,
        "title": _find(r'<div class="title">\s*<a [^>]*>([^<]*)</a>', card, "No working Title"),
        "url": url,
        "type": section,  # Drama / Movie / TV Show, from the section heading
        "content_type": content_type,
        "country": NATIONALITY_TO_COUNTRY.get(nationality, nationality or "Country Name Not Found"),
        "episodes": None,  # not shown on the calendar page
        "ranking": _parse_rank("ranking", card),
        "popularity": _parse_rank("popularity", card),
        "rating": float(rating) if rating else None,  # not rated
        "released_at": _parse_date(_find(r'<div class="release-time">([^<]+)</div>', card)),
        "synopsis": _find(r'<p class="synopsis">(.*?)</p>', card, "No synopsis available"),
        "genres": ", ".join(genres) if genres else "Default",
        "cover": cover,
        "thumbnail": cover.replace("_4c.", "_4t."),
    }


def parse_calendar(html: str) -> list:
    items = []
    sections = SECTION_RE.split(html)
    # split() gives [before, heading1, body1, heading2, body2, ...]
    for section, body in zip(sections[1::2], sections[2::2]):
        for card in body.split(CARD_START)[1:]:
            item = _parse_card(card, section)
            if item["id"] is not None:
                items.append(item)
    return items


def _age(path: str) -> float:
    return time.time() - os.path.getmtime(path) if os.path.exists(path) else float("inf")


def _read_json(path: str) -> list:
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def _fetch_calendar(scraper, year: int, quarter: int) -> list:
    page_url = f"{BASE_URL}/episode-calendar/q{quarter}-{year}"
    for attempt, delay in enumerate((0,) + RETRY_DELAYS):
        time.sleep(delay)
        response = scraper.get(
            page_url,
            params={"fragment": "1", "view": "large", "scope": "all", "tz": "Asia/Calcutta", "sort": "start-date"},
            headers={"X-Requested-With": "XMLHttpRequest", "Referer": page_url},
            timeout=120,
        )
        if response.status_code == 200:
            items = parse_calendar(response.text)
            if not items:
                raise Exception(f"URL: {response.url}. No shows found in the page (layout may have changed)")
            return items
        if attempt < len(RETRY_DELAYS):
            log.warning(f"Status {response.status_code} for {page_url}, retrying")
    raise Exception(f"URL: {response.url}. Status: {response.status_code}")


def get_seasonal_data(year: int = None, quarter: int = None, scraper=None) -> list:
    now = datetime.now()
    year = year or now.year
    quarter = quarter or ((now.month - 1) // 3) + 1

    os.makedirs(CACHE_DIR, exist_ok=True)
    cache_file = os.path.join(CACHE_DIR, f"q{quarter}-{year}.json")
    own_scraper = scraper is None
    try:
        # The lock makes concurrent callers wait for one fetch instead of all hitting the site.
        with open(cache_file + ".lock", "w", encoding="utf-8") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            if _age(cache_file) < CACHE_MAX_AGE:
                return _read_json(cache_file)
            if _age(cache_file + ".failed") < FAILURE_BACKOFF:
                raise Exception("Skipped: a fetch failed in the last few minutes")
            try:
                scraper = scraper or cffi_requests.Session(impersonate="chrome")
                items = _fetch_calendar(scraper, year, quarter)
            except Exception:
                with open(cache_file + ".failed", "w", encoding="utf-8"):
                    pass  # the marker file is the signal
                raise
            with open(cache_file + ".tmp", "w", encoding="utf-8") as f:
                json.dump(items, f)
            os.replace(cache_file + ".tmp", cache_file)
            return items
    except Exception as e:
        log.error(f"Got error while fetching calendar data. {str(e)}", exc_info=True)
        if _age(cache_file) < STALE_MAX_AGE:
            log.warning(f"Using cached data from {datetime.fromtimestamp(os.path.getmtime(cache_file))}")
            return _read_json(cache_file)
        return []
    finally:
        if own_scraper and scraper is not None:
            scraper.close()


def add_episode_counts(items: list) -> list:
    """The calendar page has no episode count; fill it in from the detail data stored in the DB.

    Never raises: if the DB is unreachable the charts still render, just without episode counts.
    """
    ids = [i["id"] for i in items if i.get("id") is not None]
    if not ids:
        return items
    try:
        from db_connection import get_db_connection  # pylint: disable=import-outside-toplevel
        from mdl_schema import TABLES  # pylint: disable=import-outside-toplevel

        found = {}
        conn = get_db_connection("MDL")
        try:
            with conn.cursor() as cur:
                for table in TABLES:
                    cur.execute(f"SELECT id, episodes FROM {table} WHERE id = ANY(%s) AND episodes > 0", (ids,))
                    found.update(cur.fetchall())
        finally:
            conn.close()
    except Exception as exc:
        log.warning("Episode counts unavailable: %s", exc)
        return items
    for item in items:
        item["episodes"] = found.get(item["id"])
    return items
