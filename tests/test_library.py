import asyncio
import copy
import json
import time
from concurrent.futures import ThreadPoolExecutor

import httpx
import pytest
from conftest import API
from mcp.server.fastmcp.exceptions import ToolError

from mcp_elevenreader import client, server
from mcp_elevenreader import content as content_module
from mcp_elevenreader import library as library_module

READS = f"{API}/v1/reader/reads/"


def book(read_id, title="Dune", **fields):
    return {"read_id": read_id, "title": title, "author": "Herbert", "char_count": 1000, **fields}


def ids(entries):
    return [e["read_id"] for e in entries]


class Library:
    """Books served by the mocked API, and the DELETE/PATCH requests it received."""

    def __init__(self, api):
        self.reads: list[dict] = []
        self.responses: dict = {}  # read_id -> status code or exception; 200 if missing
        self.fetch = api.books
        self.fetch.mock(side_effect=lambda request: httpx.Response(200, json={"items": self.reads}))
        self.delete = api.router.delete(url__startswith=READS).mock(side_effect=self._answer)
        self.patch = api.router.patch(url__startswith=READS).mock(side_effect=self._answer)

    def _answer(self, request):
        response = self.responses.get(request.url.path.rsplit("/", 1)[-1], 200)
        if isinstance(response, Exception):
            raise response
        return httpx.Response(response, json={})

    def sent(self, route):
        return [c.request.url.path.rsplit("/", 1)[-1] for c in route.calls]

    def assert_untouched(self):
        assert self.delete.call_count == 0
        assert self.patch.call_count == 0


@pytest.fixture
def library(api):
    return Library(api)


# --- deduplicate: preview ---

def test_preview_deletes_nothing_and_describes_each_copy(library):
    library.reads = [
        book("old", created_at_unix=100),
        book("new", created_at_unix=200, last_listened_char_offset=505),
    ]

    result = library_module.deduplicate()

    library.assert_untouched()
    assert result["preview"] is True
    assert result["to_delete"] == 1
    assert result["duplicates"] == [{
        "keep": {
            "read_id": "new", "title": "Dune", "author": "Herbert", "progress": "50.5%",
            "completed": False, "char_count": 1000, "added_at": 200,
        },
        "delete": [{
            "read_id": "old", "title": "Dune", "author": "Herbert", "progress": "0.0%",
            "completed": False, "char_count": 1000, "added_at": 100,
        }],
    }]
    assert "confirm=True" in result["note"]
    assert "read_ids" in result["note"]


def test_preview_without_duplicates_does_not_ask_for_confirmation(library):
    library.reads = [book("a"), book("b", title="Emma")]
    result = library_module.deduplicate()
    assert result["to_delete"] == 0
    assert "confirm=True" not in result["note"]


@pytest.mark.parametrize("tool", ["deduplicate", "mark_almost_finished"])
def test_docstring_asks_for_the_users_approval(tool):
    doc = getattr(library_module, tool).__doc__
    assert "Show the preview to" in doc
    assert "only after the user has approved" in doc


# --- deduplicate: what counts as a duplicate ---

@pytest.mark.parametrize("other", [
    {"author": "Someone else"},
    {"author": None},
    {"char_count": 1001},
    {"char_count": 0},
    {"char_count": None},
])
def test_same_title_alone_is_listed_but_not_deleted(library, other):
    library.reads = [book("a"), book("b", **other)]

    assert sorted(ids(library_module.deduplicate()["same_title_not_deleted"])) == ["a", "b"]
    result = library_module.deduplicate(confirm=True, read_ids=["a", "b"])

    library.assert_untouched()
    assert result["deleted"] == 0
    assert sorted(ids(result["same_title_not_deleted"])) == ["a", "b"]


@pytest.mark.parametrize("size", [{"char_count": 0}, {"char_count": None}, {}])
def test_reads_of_unknown_size_are_never_duplicates(library, size):
    library.reads = [{"read_id": i, "title": "Dune", "author": "Herbert", **size} for i in ("a", "b")]
    result = library_module.deduplicate(confirm=True, read_ids=["a", "b"])
    library.assert_untouched()
    assert ids(result["same_title_not_deleted"]) == ["a", "b"]


@pytest.mark.parametrize("title", [{"title": ""}, {"title": "  "}, {"title": None}, {}])
def test_reads_without_title_are_never_duplicates(library, title):
    library.reads = [{"read_id": i, "author": "Herbert", "char_count": 1000, **title} for i in ("a", "b")]
    result = library_module.deduplicate(confirm=True, read_ids=["a", "b"])
    library.assert_untouched()
    assert result["same_title_not_deleted"] == []


def test_title_is_trimmed_and_case_insensitive(library):
    library.reads = [book("a", title="Dune", created_at_unix=1), book("b", title=" DUNE ", created_at_unix=2)]
    result = library_module.deduplicate(confirm=True, read_ids=["b"])
    assert library.sent(library.delete) == ["b"]
    assert result["failed"] == []


def test_missing_and_null_authors_match(library):
    library.reads = [{"read_id": "a", "title": "Dune", "char_count": 9}, book("b", author=None, char_count=9)]
    assert library_module.deduplicate()["to_delete"] == 1


def test_read_listed_twice_is_not_its_own_duplicate(library):
    library.reads = [book("a"), book("a")]
    result = library_module.deduplicate(confirm=True, read_ids=["a"])
    library.assert_untouched()
    assert result["same_title_not_deleted"] == []


def test_duplicates_next_to_a_different_edition(library):
    library.reads = [book("a", created_at_unix=1), book("b", created_at_unix=2), book("other", char_count=5)]
    result = library_module.deduplicate(confirm=True, read_ids=["b"])
    assert library.sent(library.delete) == ["b"]
    assert ids(result["kept"]) == ["a"]
    assert sorted(ids(result["same_title_not_deleted"])) == ["a", "other"]


# --- deduplicate: which copy is kept ---

@pytest.mark.parametrize("kept, other", [
    # progress wins over age
    (
        {"last_listened_char_offset": 10, "created_at_unix": 200},
        {"last_listened_char_offset": 0, "created_at_unix": 100},
    ),
    ({"last_listened_char_offset": 20}, {"last_listened_char_offset": 10}),
    ({"last_listened_char_offset": 1}, {"last_listened_char_offset": None}),
    # completed wins over progress
    (
        {"completed_at_unix": 5, "last_listened_char_offset": 0, "created_at_unix": 200},
        {"completed_at_unix": None, "last_listened_char_offset": 999, "created_at_unix": 100},
    ),
    # then the oldest, whichever field the API sends
    ({"created_at_unix": 100}, {"created_at_unix": 200}),
    ({"added_at_unix": 100}, {"added_at_unix": 200}),
    ({"created_at_unix": None, "added_at_unix": 100}, {"created_at_unix": 200, "added_at_unix": None}),
    ({"created_at_unix": 100}, {}),
    ({"created_at_unix": 100}, {"created_at_unix": None, "added_at_unix": None}),
])
@pytest.mark.parametrize("kept_first", [True, False])
def test_kept_copy(library, kept, other, kept_first):
    library.reads = [book("kept", **kept), book("other", **other)]
    if not kept_first:
        library.reads.reverse()

    result = library_module.deduplicate(confirm=True, read_ids=["kept", "other"])

    assert library.sent(library.delete) == ["other"]
    assert ids(result["kept"]) == ["kept"]
    assert ids(result["items"]) == ["other"]
    assert result["failed"] == []


def test_no_dates_at_all_still_keeps_one_copy(library):
    library.reads = [book("a"), book("b"), book("c", created_at_unix=None)]
    result = library_module.deduplicate(confirm=True, read_ids=["a", "b", "c"])
    assert result["deleted"] == 2
    assert len(result["kept"]) == 1


# --- deduplicate: deleting ---

@pytest.mark.parametrize("args", [{}, {"read_ids": None}, {"read_ids": []}])
def test_confirm_without_read_ids_deletes_nothing(library, args):
    library.reads = [book("a", created_at_unix=1), book("b", created_at_unix=2)]
    result = library_module.deduplicate(confirm=True, **args)
    library.assert_untouched()
    assert result["deleted"] == 0
    assert "Nothing was deleted" in result["note"]
    assert "read_ids" in result["note"]


def test_read_ids_without_confirm_is_only_a_preview(library):
    library.reads = [book("a", created_at_unix=1), book("b", created_at_unix=2)]
    assert library_module.deduplicate(read_ids=["b"])["preview"] is True
    library.assert_untouched()


def test_only_approved_copies_are_deleted(library):
    library.reads = [book(i, created_at_unix=n) for n, i in enumerate(["keep", "b", "c"], 1)]
    library.reads += [book(i, title="Emma", created_at_unix=n) for n, i in enumerate(["emma", "emma2"], 1)]

    result = library_module.deduplicate(confirm=True, read_ids=["c", "c"])

    assert library.sent(library.delete) == ["c"]
    assert ids(result["items"]) == ["c"]
    assert ids(result["kept"]) == ["keep"]
    assert result["not_deleted"] == []


def test_copy_that_appeared_after_the_preview_is_not_deleted(library):
    library.reads = [book("a", created_at_unix=1), book("b", created_at_unix=2)]
    approved = ids(library_module.deduplicate()["duplicates"][0]["delete"])

    library.reads = [*library.reads, book("new", created_at_unix=3)]
    library_module.deduplicate(confirm=True, read_ids=approved)

    assert library.fetch.call_count == 2
    assert library.sent(library.delete) == ["b"]


def test_approved_copy_that_is_now_the_one_to_keep(library):
    library.reads = [book("a", created_at_unix=1), book("b", created_at_unix=2)]
    assert ids(library_module.deduplicate()["duplicates"][0]["delete"]) == ["b"]

    # The user listens to "b" after the preview
    library.reads = [book("a", created_at_unix=1), book("b", created_at_unix=2, last_listened_char_offset=50)]
    result = library_module.deduplicate(confirm=True, read_ids=["b"])

    library.assert_untouched()
    assert result["deleted"] == 0
    assert result["not_deleted"] == [{"title": "Dune", "read_id": "b", "reason": "It is now the copy to keep"}]


def test_approved_copy_that_became_the_last_one(library):
    library.reads = [book("b", created_at_unix=2)]  # the copy to keep was deleted after the preview
    result = library_module.deduplicate(confirm=True, read_ids=["b"])
    library.assert_untouched()
    assert result["not_deleted"] == [{"title": "Dune", "read_id": "b", "reason": "It is no longer a duplicate"}]


def test_approved_id_that_is_not_in_the_library(library):
    library.reads = [book("a", created_at_unix=1), book("b", created_at_unix=2)]
    result = library_module.deduplicate(confirm=True, read_ids=["gone", "b"])
    assert library.sent(library.delete) == ["b"]
    assert result["not_deleted"] == [{"title": "", "read_id": "gone", "reason": "It is not in the library"}]


def test_approving_every_copy_still_keeps_one(library):
    library.reads = [book(i, created_at_unix=n) for n, i in enumerate(["a", "b", "c"], 1)]
    result = library_module.deduplicate(confirm=True, read_ids=["a", "b", "c"])
    assert library.sent(library.delete) == ["b", "c"]
    assert ids(result["not_deleted"]) == ["a"]


@pytest.mark.parametrize("response", [500, 401, 302, httpx.ReadTimeout("timed out")])
def test_one_failed_delete_does_not_stop_the_others(library, response):
    library.reads = [book(i, created_at_unix=n) for n, i in enumerate(["keep", "bad", "c", "d"], 1)]
    library.responses["bad"] = response

    result = library_module.deduplicate(confirm=True, read_ids=["bad", "c", "d"])

    assert library.sent(library.delete) == ["bad", "c", "d"]
    assert result["deleted"] == 2
    assert ids(result["items"]) == ["c", "d"]
    assert ids(result["failed"]) == ["bad"]
    assert result["failed"][0]["error"]


def test_404_counts_as_already_gone(library):
    library.reads = [book(i, created_at_unix=n) for n, i in enumerate(["keep", "gone", "c"], 1)]
    library.responses["gone"] = 404

    result = library_module.deduplicate(confirm=True, read_ids=["gone", "c"])

    assert ids(result["already_gone"]) == ["gone"]
    assert ids(result["items"]) == ["c"]
    assert result["failed"] == []


@pytest.mark.parametrize("status", [200, 404, 500])
def test_cache_is_invalidated_after_any_delete_attempt(library, status):
    library.reads = [book("a", created_at_unix=1), book("b", created_at_unix=2)]
    library.responses["b"] = status
    library_module.deduplicate(confirm=True, read_ids=["b"])
    assert library.delete.call_count == 1

    fetches = library.fetch.call_count
    library_module.list_all_reads()
    assert library.fetch.call_count == fetches + 1


def test_cached_list_is_not_changed(library):
    library.reads = [
        book("b", created_at_unix=2), book("a", created_at_unix=1), book("c", char_count=None), book("d", title=None),
    ]
    cached = library_module._fetch_all_reads()
    before = copy.deepcopy(cached)

    library_module.deduplicate()
    library_module.mark_almost_finished()
    assert library_module._reads_cache["data"] is cached
    assert cached == before

    library_module.deduplicate(confirm=True, read_ids=["a", "b"])
    assert cached == before


# --- mark_almost_finished ---

def test_mark_preview_changes_nothing(library):
    library.reads = [
        book("almost", last_listened_char_offset=980, created_at_unix=7),
        book("half", last_listened_char_offset=500),
        book("end", last_listened_char_offset=1000),
        book("completed", last_listened_char_offset=980, completed_at_unix=1),
        book("nulls", last_listened_char_offset=None, char_count=None),
        book("unstarted", last_listened_char_offset=None),
    ]

    result = library_module.mark_almost_finished()

    library.assert_untouched()
    assert result["to_mark"] == 1
    assert result["items"] == [{
        "read_id": "almost", "title": "Dune", "author": "Herbert", "progress": "98.0%",
        "completed": False, "char_count": 1000, "added_at": 7,
    }]
    assert "confirm=True" in result["note"]
    assert "read_ids" in result["note"]


def test_mark_confirm_uses_a_fresh_library(library):
    library.reads = [book("a", last_listened_char_offset=980)]
    assert ids(library_module.mark_almost_finished()["items"]) == ["a"]

    library.reads = [
        book("a", last_listened_char_offset=100), book("b", last_listened_char_offset=990, char_count=1001),
    ]
    result = library_module.mark_almost_finished(confirm=True, read_ids=["a", "b"])

    assert library.sent(library.patch) == ["b"]
    assert json.loads(library.patch.calls.last.request.content) == {"last_listened_char_offset": 1001}
    assert result["marked_completed"] == 1
    assert ids(result["not_marked"]) == ["a"]
    assert result["failed"] == []


@pytest.mark.parametrize("args", [{}, {"read_ids": None}, {"read_ids": []}])
def test_mark_confirm_without_read_ids_changes_nothing(library, args):
    library.reads = [book("a", last_listened_char_offset=980)]
    result = library_module.mark_almost_finished(confirm=True, **args)
    library.assert_untouched()
    assert result["marked_completed"] == 0
    assert "Nothing was changed" in result["note"]
    assert "read_ids" in result["note"]


def test_mark_read_ids_without_confirm_is_only_a_preview(library):
    library.reads = [book("a", last_listened_char_offset=980)]
    assert library_module.mark_almost_finished(read_ids=["a"])["preview"] is True
    library.assert_untouched()


def test_only_approved_books_are_marked(library):
    library.reads = [book(i, last_listened_char_offset=980) for i in ("a", "b", "c")]
    result = library_module.mark_almost_finished(confirm=True, read_ids=["b", "b"])
    assert library.sent(library.patch) == ["b"]
    assert ids(result["items"]) == ["b"]
    assert result["not_marked"] == []


def test_approved_books_that_do_not_qualify_are_listed_with_the_reason(library):
    library.reads = [
        book("half", last_listened_char_offset=500),
        book("end", last_listened_char_offset=1000),
        book("completed", last_listened_char_offset=980, completed_at_unix=1),
        book("no-size", char_count=None),
    ]

    result = library_module.mark_almost_finished(confirm=True, read_ids=["half", "end", "completed", "no-size", "gone"])

    library.assert_untouched()
    assert result["marked_completed"] == 0
    assert {e["read_id"]: e["reason"] for e in result["not_marked"]} == {
        "half": "Its progress is below the threshold (0.97)",
        "end": "It is already finished",
        "completed": "It is already finished",
        "no-size": "Its size is unknown",
        "gone": "It is not in the library",
    }


def test_mark_respects_the_threshold(library):
    library.reads = [book("a", last_listened_char_offset=900), book("b", last_listened_char_offset=899)]
    assert ids(library_module.mark_almost_finished(0.9)["items"]) == ["a"]


@pytest.mark.parametrize("response", [500, 404, httpx.ReadTimeout("timed out")])
def test_one_failed_mark_does_not_stop_the_others(library, response):
    library.reads = [book(i, last_listened_char_offset=980) for i in ("bad", "b", "c")]
    library.responses["bad"] = response

    result = library_module.mark_almost_finished(confirm=True, read_ids=["bad", "b", "c"])

    assert library.sent(library.patch) == ["bad", "b", "c"]
    assert result["marked_completed"] == 2
    assert ids(result["items"]) == ["b", "c"]
    assert ids(result["failed"]) == ["bad"]
    assert result["failed"][0]["error"]
    assert library_module._reads_cache["data"] is None


# --- list_reads and search_reads ---

def found(**filters):
    return ids(library_module.search_reads(**filters)["reads"])


def test_compact_read_accepts_nulls(library):
    fields = ["char_count", "last_listened_char_offset", "title", "language", "word_count", "author"]
    library.reads = [{"read_id": "nulls", **dict.fromkeys(fields)}, {"read_id": "missing"}]
    for read in library_module.list_reads()["reads"]:
        assert {k: v for k, v in read.items() if k not in ("read_id", "added_at")} == {
            "title": "", "author": "", "language": "", "progress": "0%", "finished": False, "word_count": 0,
        }


def test_list_all_reads_returns_only_a_few_fields(library):
    library.reads = [book("a", last_listened_char_offset=500, language="pt", word_count=9)]
    assert library_module.list_all_reads() == {
        "total": 1,
        "next_offset": None,
        "reads": [{"read_id": "a", "title": "Dune", "author": "Herbert", "progress": "50%", "finished": False}],
    }


def test_list_all_reads_in_parts(library):
    library.reads = [book(str(i)) for i in range(5)]
    first = library_module.list_all_reads(limit=3)
    assert (ids(first["reads"]), first["total"], first["next_offset"]) == (["0", "1", "2"], 5, 3)
    last = library_module.list_all_reads(limit=3, offset=3)
    assert (ids(last["reads"]), last["total"], last["next_offset"]) == (["3", "4"], 5, None)
    assert library_module.list_all_reads(limit=5)["next_offset"] is None
    assert library_module.list_all_reads(offset=9)["reads"] == []


def test_list_all_reads_returns_500_books_by_default(library):
    library.reads = [book(str(i)) for i in range(501)]
    result = library_module.list_all_reads()
    assert (len(result["reads"]), result["next_offset"]) == (500, 500)


@pytest.mark.parametrize("args, message", [({"limit": 0}, "limit must be 1"), ({"offset": -1}, "offset must be 0")])
def test_list_all_reads_refuses_invalid_arguments(library, args, message):
    with pytest.raises(ValueError, match=message):
        library_module.list_all_reads(**args)


@pytest.mark.parametrize("tool", ["list_reads", "search_reads"])
def test_pagination(library, tool):
    library.reads = [book(str(i)) for i in range(5)]
    call = getattr(library_module, tool)

    result = call(page=2, page_size=2)
    assert ids(result.pop("reads")) == ["2", "3"]
    assert result == {"page": 2, "page_size": 2, "total": 5, "total_pages": 3}
    assert ids(call(page=3, page_size=2)["reads"]) == ["4"]
    assert call(page=4, page_size=2)["reads"] == []
    assert call(page_size=100)["total_pages"] == 1


@pytest.mark.parametrize("tool", ["list_reads", "search_reads"])
@pytest.mark.parametrize("args, message", [
    ({"page": 0}, "page must be 1 or more"),
    ({"page": -1}, "page must be 1 or more"),
    ({"page_size": 0}, "page_size must be between 1 and 100"),
    ({"page_size": 101}, "page_size must be between 1 and 100"),
])
def test_invalid_page_is_refused(library, tool, args, message):
    with pytest.raises(ValueError, match=message):
        getattr(library_module, tool)(**args)
    assert library.fetch.call_count == 0


def test_search_returns_the_same_as_list_reads_without_filters(library):
    library.reads = [book("a"), {"read_id": "nulls", "title": None, "author": None, "language": None}]
    assert library_module.search_reads() == library_module.list_reads()


@pytest.mark.parametrize("query, expected", [
    ("acao", ["acao"]),
    ("AÇÃO", ["acao"]),
    ("ac\u0327a\u0303o", ["acao"]),  # decomposed accents
    ("cao", ["acao"]),
    ("humana acao", ["acao"]),
    ("acao mises", ["acao"]),  # one word in the title, the other in the author
    ("acao dune", []),
    ("herbert", ["dune"]),
    ("  ", ["acao", "dune", "nulls"]),
    ("nothing", []),
])
def test_search_by_query(library, query, expected):
    library.reads = [
        book("acao", title="Ação Humana", author="Ludwig von Mises"),
        book("dune"),
        book("nulls", title=None, author=None),
    ]
    assert found(query=query) == expected


def test_search_by_author_ignores_the_title(library):
    library.reads = [
        book("by", author="José Saramago"), book("about", title="Jose Saramago", author="X"), book("null", author=None),
    ]
    assert found(author="jose sar") == ["by"]
    assert found(query="jose") == ["by", "about"]


@pytest.mark.parametrize("language, expected", [
    ("pt", ["pt", "pt-BR", "pt_BR"]),
    ("PT", ["pt", "pt-BR", "pt_BR"]),
    ("pt-br", ["pt-BR", "pt_BR"]),
    ("p", []),
    ("en", ["en"]),
])
def test_search_by_language(library, language, expected):
    library.reads = [book(str(code), language=code) for code in ("pt", "pt-BR", "pt_BR", "en", "ptx", None)]
    assert found(language=language) == expected


def test_search_by_status(library):
    library.reads = [
        book("new", last_listened_char_offset=0),
        book("null", last_listened_char_offset=None),
        book("barely", last_listened_char_offset=1),  # shown as 0%
        book("half", last_listened_char_offset=500),
        book("rounded", last_listened_char_offset=996),  # shown as 100%
        book("end", last_listened_char_offset=1000),
        book("completed", completed_at_unix=5),
    ]
    assert found(status="not_started") == ["new", "null"]
    assert found(status="in_progress") == ["barely", "half"]
    assert found(status="finished") == ["rounded", "end", "completed"]
    assert all(read["finished"] for read in library_module.search_reads(status="finished")["reads"])
    assert len(found(status="any")) == 7


def test_search_refuses_an_unknown_status(library):
    with pytest.raises(ValueError, match="any, not_started, in_progress, finished"):
        library_module.search_reads(status="done")
    assert library.fetch.call_count == 0


def test_search_combines_filters_and_counts_only_matches(library):
    library.reads = [
        book("a", language="pt"), book("b", language="en"), book("c", language="pt", completed_at_unix=1),
        book("d", language="pt-BR"),
    ]
    result = library_module.search_reads(
        query="dune", author="herbert", language="pt", status="not_started", page_size=1
    )
    assert ids(result["reads"]) == ["a"]
    assert (result["total"], result["total_pages"]) == (2, 2)


# --- get_read_content ---

class Content:
    """HTML served by the mocked API for any read."""

    def __init__(self, api):
        self.html = ""
        self.status = 200
        self.route = api.router.get(url__regex=rf"{READS}[^/]+/simple-html").mock(
            side_effect=lambda request: httpx.Response(self.status, html=self.html)
        )


@pytest.fixture
def content(api):
    return Content(api)


def read_pages(limit, format="text"):
    pages = []
    offset = 0
    while offset is not None:
        page = content_module.get_read_content("a", offset, limit, format)
        assert page["offset"] == offset
        assert 0 < len(page["content"]) <= limit
        assert page["next_offset"] is None or page["next_offset"] == offset + len(page["content"])
        pages.append(page["content"])
        offset = page["next_offset"]
    return pages


@pytest.mark.parametrize("html, text", [
    ("<p>One</p><p>Two</p>", "One\n\nTwo"),
    ("<h1>Title</h1>\n<div><div><p>One</p></div></div>\n\n<p>Two</p>", "Title\n\nOne\n\nTwo"),
    ("<ul><li>a</li><li>b</li></ul>", "a\n\nb"),
    ("<table><tr><td>a</td><td>b</td></tr><tr><td>c</td></tr></table>", "a b\n\nc"),
    ("a<br>b<br/> c", "a\nb\nc"),
    ("a<br><br><br>b", "a\n\nb"),
    ("a<br></p>b", "a\n\nb"),
    ("fo<b>o</b> <i>bar</i>\n  baz ", "foo bar baz"),
    ("<p>  a \t\r\n b </p>", "a b"),
    ("Tom &amp; Jerry &lt;3 &#233; &eacute;", "Tom & Jerry <3 é é"),
    ("a&nbsp;b<p>&nbsp;</p>c", "a b\n\nc"),
    ("<html><head><title>T</title><style>p{}</style></head><body><p>a</p></body></html>", "a"),
    ("<head><meta charset='utf-8'><title>T</title><body>a", "a"),
    ("<head><title>T</title><p>a</p>", "a"),
    ("<title>T</title><p>a</p>", "a"),
    ("a<script>if (x < 1) { '<p>no</p>' }</script><style>b{}</style> b", "a b"),
    ("<script src='x'/><p>a</p>", "a"),
    ("a<!-- no -->b", "ab"),
    ("<p>a</p><pre>\nx  = 1\n\n\n  y\n</pre><p>b  c</p>", "a\n\nx  = 1\n\n\n  y\n\nb c"),
    ("<pre>a<br>  <b>b</b>\r\n  c</pre>", "a\n  b\n  c"),
    ("</pre>a  b", "a b"),
    ("", ""),
])
def test_html_to_text(content, html, text):
    content.html = html
    result = content_module.get_read_content("a")
    assert result == {
        "read_id": "a", "format": "text", "content": text, "offset": 0, "total_chars": len(text), "next_offset": None,
    }


BOOK_HTML = "<h1>Title</h1>" + "".join(
    f"<p>Paragraph {i} with <b>some</b> words, açãõ and{' more' * (i % 7)}.</p><pre>  x\n\n\n  y{i}</pre>"
    for i in range(40)
) + f"<p>{'x' * 250} end</p>"


@pytest.mark.parametrize("format", ["text", "html"])
@pytest.mark.parametrize("limit", [1, 2, 3, 7, 17, 100, 999, 100000])
def test_pages_add_up_to_the_full_content(content, limit, format):
    content.html = BOOK_HTML
    full = content_module.get_read_content("a", limit=100000, format=format)
    assert full["next_offset"] is None
    assert full["total_chars"] == len(full["content"])
    if format == "html":
        assert full["content"] == BOOK_HTML

    assert "".join(read_pages(limit, format)) == full["content"]
    assert content.route.call_count == 1


def test_page_ends_after_a_paragraph_or_a_word(content):
    content.html = "<p>aaa bbb ccc</p><p>ddd eee fff</p>"
    assert read_pages(20) == ["aaa bbb ccc\n\n", "ddd eee fff"]
    assert read_pages(10) == ["aaa bbb ", "ccc\n\n", "ddd eee ", "fff"]


def test_paragraph_near_the_start_does_not_make_a_short_page(content):
    content.html = "<p>a</p><p>bbb ccc ddd eee fff</p>"
    assert read_pages(16)[0] == "a\n\nbbb ccc ddd "


def test_word_longer_than_the_limit_still_advances(content):
    content.html = "x" * 25
    assert read_pages(10) == ["x" * 10, "x" * 10, "x" * 5]


@pytest.mark.parametrize("format", ["text", "html"])
@pytest.mark.parametrize("offset", [3, 50])
def test_offset_past_the_end_returns_an_empty_page(content, format, offset):
    content.html = "abc"
    result = content_module.get_read_content("a", offset=offset, format=format)
    assert (result["content"], result["total_chars"], result["next_offset"]) == ("", 3, None)


@pytest.mark.parametrize("args, message", [
    ({"offset": -1}, "offset must be 0 or more"),
    ({"limit": 0}, "limit must be between 1 and 100000"),
    ({"limit": 100001}, "limit must be between 1 and 100000"),
    ({"format": "markdown"}, "Valid values: text, html"),
])
def test_invalid_content_arguments_are_refused(content, args, message):
    with pytest.raises(ValueError, match=message):
        content_module.get_read_content("a", **args)
    assert content.route.call_count == 0


def test_content_request(content):
    content_module.get_read_content("u:a/b")
    url = content.route.calls.last.request.url
    assert url.raw_path == b"/v1/reader/reads/u%3Aa%2Fb/simple-html?make_pageable=false"


def test_content_is_downloaded_once_per_read_until_it_expires(content):
    content.html = "<p>old</p>"
    content_module.get_read_content("a")
    content_module.get_read_content("a", format="html")
    assert content.route.call_count == 1
    content_module.get_read_content("b")
    assert content.route.call_count == 2

    ttl = content_module._content_cache["a"]["expires_at"] - time.time()
    assert 290 < ttl <= 300
    content_module._content_cache["a"]["expires_at"] = time.time() - 1
    content.html = "<p>new</p>"
    assert content_module.get_read_content("a")["content"] == "new"
    assert content.route.call_count == 3


def test_content_cache_keeps_only_the_last_reads(content):
    for read_id in ("a", "b", "c", "d"):
        content_module.get_read_content(read_id)
    assert list(content_module._content_cache) == ["b", "c", "d"]


def test_failed_download_is_not_cached(content):
    content.status = 500
    with pytest.raises(client.ApiError, match="500"):
        content_module.get_read_content("a")
    content.status, content.html = 200, "ok"
    assert content_module.get_read_content("a")["content"] == "ok"


def test_content_cache_with_concurrent_calls(content):
    content.html = BOOK_HTML
    expected = content_module.get_read_content("0")["content"]
    with ThreadPoolExecutor(8) as pool:
        results = list(pool.map(lambda i: content_module.get_read_content(str(i % 5))["content"], range(60)))
    assert results == [expected] * 60
    assert len(content_module._content_cache) <= 3


def test_content_docstring_warns_about_offsets():
    doc = " ".join(content_module.get_read_content.__doc__.split())
    assert "Offsets count characters of the returned format" in doc
    assert "not the listening position used by update_progress" in doc


# --- Other tools ---

def test_instructions_point_to_search_reads():
    assert "Find a book: search_reads" in server.mcp.instructions
    assert "use search_reads instead" in library_module.list_all_reads.__doc__



def test_update_progress_invalidates_the_cache(library):
    library.reads = [book("a")]
    library_module.list_all_reads()
    library_module.list_all_reads()
    assert library.fetch.call_count == 1

    library.reads = [book("a", last_listened_char_offset=500)]
    library_module.update_progress("a", 500)

    assert library_module.list_all_reads()["reads"][0]["progress"] == "50%"


def test_read_id_is_encoded_as_a_single_path_segment(library):
    assert client._encode_read_id("u:a/b?c#d e%") == "u%3Aa%2Fb%3Fc%23d%20e%25"
    library_module.delete_read("u:a/b?c")
    assert library.delete.calls.last.request.url.raw_path == b"/v1/reader/reads/u%3Aa%2Fb%3Fc"


def test_calls_through_the_mcp_layer(library, content):
    def call(name, **args):
        result = asyncio.run(server.mcp.call_tool(name, args))
        blocks = result[0] if isinstance(result, tuple) else result
        return json.loads(blocks[0].text)

    with pytest.raises(ToolError, match="any, not_started, in_progress, finished"):
        call("search_reads", status="done")

    library.reads = [book(i, created_at_unix=n) for n, i in enumerate(["a", "b", "c"], 1)]
    assert call("deduplicate", confirm=True)["deleted"] == 0
    library.assert_untouched()
    assert call("deduplicate", confirm=True, read_ids=["c"])["deleted"] == 1
    assert library.sent(library.delete) == ["c"]

    content.html = "<p>a</p>"
    page = call("get_read_content", read_id="a")
    assert page["content"] == "a"
    assert page["next_offset"] is None


def test_every_tool_has_the_right_annotations():
    read_only = {
        "list_reads", "list_all_reads", "search_reads", "get_read", "get_read_content", "upload_status",
        "list_voices", "get_voice", "get_config", "get_customer", "get_collections", "get_bookmarks",
    }
    destructive = {"delete_read", "deduplicate", "add_directory"}
    other_writers = {
        "add_url", "add_document", "resume_upload", "update_config", "update_progress", "mark_almost_finished",
        "cancel_upload", "retry_failed",
    }
    tools = {t.name: t.annotations for t in asyncio.run(server.mcp.list_tools())}

    assert len(tools) == 23
    assert {n for n, a in tools.items() if a.readOnlyHint} == read_only
    assert {n for n, a in tools.items() if a.destructiveHint} == destructive
    assert {n for n, a in tools.items() if a.destructiveHint is False} == other_writers
