# pylint: disable=redefined-outer-name,unused-argument,protected-access,import-outside-toplevel,line-too-long,use-implicit-booleaness-not-comparison
# (pytest fixtures are injected by parameter name, tests poke at module internals, and the data tables are wide)
"""Fakes shared by the tests."""


class Response:
    def __init__(self, status_code=200, text="", url="https://mydramalist.com/x", payload=None):
        self.status_code, self.text, self.url, self._payload = status_code, text, url, payload

    def json(self):
        return self._payload

    def raise_for_status(self):
        if self.status_code >= 400:
            raise Exception(f"HTTP {self.status_code} for {self.url}")


class FakeSession:
    """Stands in for curl_cffi's Session. `plan` maps url -> status / Response / Exception / list of those
    (consumed in order, the last one repeats); `default` is used for unknown urls."""

    def __init__(self, plan=None, default=200, text="<html></html>"):
        self.plan, self.default, self.text, self.calls, self.closed = dict(plan or {}), default, text, [], False

    def get(self, url, **kwargs):
        self.calls.append((url, kwargs))
        step = self.plan.get(url, self.default)
        if isinstance(step, list):
            step = step.pop(0) if len(step) > 1 else step[0]
        if isinstance(step, Exception):
            raise step
        if isinstance(step, Response):
            return step
        return Response(step, self.text, url)

    def close(self):
        self.closed = True


def show_page(page_type="Drama", episodes=16, synopsis="A full synopsis.", edit_link=True):
    """The parts of a MyDramaList show page the detail parser reads."""
    syn = ""
    if synopsis is not None:
        tail = (
            '<a href="/edit/titles/details?id=1&lang=en-US" class="text-primary">Edit Translation</a>'
            if edit_link
            else ""
        )
        syn = f'<div class="show-synopsis">    <p> <span>{synopsis}</span> {tail}</p>  <ul id="langs"><li>English</li></ul>  </div>'
    eps = f'<li class="list-item p-a-0"><b class="inline">Episodes:</b> {episodes}</li>' if episodes is not None else ""
    return (
        f'<html>{syn}<div class="show-detailsxss"><ul class="list m-a-0">'
        f'<li class="list-item p-a-0"><b class="inline">Type:</b> {page_type}</li>{eps}</ul></div></html>'
    )


# Columns of the migrated MDL tables, in order, for the insight tests' row builders.
COLS = (
    "id",
    "title",
    "episodes",
    "ranking",
    "best_ranking",
    "popularity",
    "best_popularity",
    "country",
    "content_type",
    "record_type",
    "synopsis",
    "released_at",
    "url",
    "genres",
    "rating",
    "best_rating",
    "insert_ts",
    "update_ts",
    "checked_ts",
)
