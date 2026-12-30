import warnings
from datetime import datetime
import pandas as pd
from db_connection import get_db_connection


warnings.filterwarnings("ignore")
ETL_TIME = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
TABLES = ("tv", "drama", "movie")


def table_for(item_type: str) -> str:
    """MDL type -> table. Specials live with dramas; "TV Program" is the show page's name for "TV Show"."""
    if item_type == "Movie":
        return "movie"
    if item_type in ("Drama", "Special"):
        return "drama"
    return "tv"


def move_if_reclassified(cur, item_id: int, table_name: str) -> None:
    """MDL can retype a title (TV Show -> Drama, Drama -> Movie, ...). Move any row with this id
    from another table into table_name, keeping its history (best_*, insert_ts); the normal
    update that follows refreshes the rest."""
    for other in TABLES:
        if other == table_name:
            continue
        cur.execute(f'SELECT 1 FROM {other} WHERE "id" = %s', (item_id,))
        if cur.fetchone():
            cur.execute(f'INSERT INTO {table_name} SELECT * FROM {other} WHERE "id" = %s', (item_id,))
            cur.execute(f'DELETE FROM {other} WHERE "id" = %s', (item_id,))
            print(f"{ETL_TIME} INFO: Moved id {item_id} from {other} to {table_name} (type changed on MDL)")


def inset_into_db(content_list: list) -> int:
    affected_rec_cnt = 0

    try:
        conn = get_db_connection(system_name="MDL")
        with conn, conn.cursor() as cur:
            for item in content_list:
                # A savepoint per row, so one bad row doesn't abort the rest of the batch.
                cur.execute("SAVEPOINT item")
                try:
                    item_id = item.get("id")
                    if item_id is None:
                        raise Exception(f"ID Not Found. {item}")

                    title = item.get("title", "No working Title")
                    episodes = item.get("episodes", 0)
                    ranking = item.get("ranking", 999999)
                    popularity = item.get("popularity", 999999)
                    country = item.get("country", "Country Name Not Found")
                    content_type = item.get("content_type", "Content Type Not Found")
                    item_type = item.get("type")
                    if item_type is None:
                        raise Exception(f"Type Not Found. {item}")

                    released_at = item.get("released_at", "2099-12-31")
                    try:
                        datetime.strptime(released_at, "%Y-%m-%d")
                    except Exception:
                        released_at = "2099-12-31"

                    url = f"https://mydramalist.com{item.get('url', '')}"
                    genres = item.get("genres", "Default")
                    thumbnail = item.get("thumbnail", "https://i.mydramalist.com/_4t.jpg")
                    cover = item.get("cover", "https://i.mydramalist.com/_4c.jpg")
                    rating = item.get("rating") or 0  # column is numeric(4,2)
                    synopsis = item.get("synopsis") or "No synopsis available"

                    table_name = table_for(item_type)
                    move_if_reclassified(cur, item_id, table_name)

                    fetch_query = f'SELECT * FROM {table_name} WHERE "id" = %s;'
                    result = pd.read_sql(fetch_query, conn, params=(item_id,))

                    if len(result) == 0:
                        insert_query = f"""
                        INSERT INTO {table_name} 
                        ("id", "title", "episodes", "ranking", 
                        "best_ranking", "popularity", "best_popularity", 
                        "country", "content_type", "record_type", "synopsis",
                        "released_at", "url", "genres", "thumbnail",
                        "cover", "rating", "best_rating", "insert_ts", "update_ts") 
                        VALUES 
                        (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s);
                        """
                        cur.execute(insert_query, (
                            item_id, title, episodes, ranking, ranking, popularity, popularity,
                            country, content_type, item_type, synopsis, released_at, url, genres,
                            thumbnail, cover, rating, rating, ETL_TIME, ETL_TIME
                        ))
                        affected_rec_cnt += 1
                    else:
                        update_query = f"""
                        UPDATE {table_name} SET 
                        "title" = %s,
                        "episodes" = COALESCE(%s, "episodes"), 
                        "ranking" = %s, 
                        "best_ranking" = case when ("best_ranking" > %s) then %s else "best_ranking" end,
                        "popularity" = %s, 
                        "best_popularity" = case when ("best_popularity" > %s) then %s else "best_popularity" end,
                        "country" = %s,
                        "content_type" = %s, 
                        "record_type" = %s,
                        "synopsis" = CASE  -- the calendar only has a cut-off synopsis; keep a full one already stored
                            WHEN "synopsis" IS NULL OR "synopsis" IN ('No synopsis available', 'Remove ads')
                                 OR "synopsis" LIKE '%%...' THEN %s
                            ELSE "synopsis" END, 
                        "released_at" = %s, 
                        "url" = %s, 
                        "genres" = %s, 
                        "thumbnail" = %s, 
                        "cover" = %s, 
                        "rating" = %s, 
                        "best_rating" = case when ("best_rating" < %s) then %s else "best_rating" end,
                        "update_ts" = %s
                        WHERE "id" = %s;
                        """
                        cur.execute(update_query, (
                            title, episodes, ranking, ranking, ranking, popularity, popularity, popularity,
                            country, content_type, item_type, synopsis, released_at, url, genres,
                            thumbnail, cover, rating, rating, rating, ETL_TIME, item_id
                        ))
                        affected_rec_cnt += 1
                except Exception as e:
                    cur.execute("ROLLBACK TO SAVEPOINT item")
                    print(f"{ETL_TIME} WARNING: {str(e)}")
            conn.commit()
        return affected_rec_cnt

    except Exception as e:
        print(f"{ETL_TIME} ERROR: {str(e)}")
        return affected_rec_cnt
