"""The library: cached list of reads, search, duplicates, deletion and listening progress."""

import threading
import time
import unicodedata

from mcp_elevenreader.app import DESTRUCTIVE, READ_ONLY, WRITE, mcp
from mcp_elevenreader.client import _check, _client, _encode_read_id

_reads_cache = {"data": None, "expires_at": 0}
_reads_lock = threading.Lock()
CACHE_TTL = 60  # seconds
MAX_PAGE_SIZE = 100
STATUSES = ("any", "not_started", "in_progress", "finished")


def _compact_read(read: dict) -> dict:
    """Extract only essential fields from a read."""
    char_count = read.get("char_count") or 0
    offset = read.get("last_listened_char_offset") or 0
    progress = round(offset / char_count * 100) if char_count else 0
    return {
        "read_id": read["read_id"],
        "title": read.get("title") or "",
        "author": read.get("author") or "",
        "language": read.get("language") or "",
        "progress": f"{progress}%",
        "finished": bool(read.get("completed_at_unix") or progress >= 100),
        "word_count": read.get("word_count") or 0,
        "added_at": read.get("added_at_unix", 0),
    }


def _invalidate_cache():
    """Invalidate reads cache after mutations."""
    with _reads_lock:
        _reads_cache["data"] = None
        _reads_cache["expires_at"] = 0


def _fetch_all_reads() -> list[dict]:
    """Fetch all reads from API using collections/books (full history). Cached for 60s."""
    with _reads_lock:
        if _reads_cache["data"] and _reads_cache["expires_at"] > time.time():
            return _reads_cache["data"]
    all_reads = []
    cursor = None
    with _client() as c:
        while True:
            params = {"page_size": 500}
            if cursor:
                params["next_cursor"] = cursor
            r = c.get("/v1/reader/collections/books", params=params)
            _check(r)
            data = r.json()
            all_reads.extend(data.get("items", []))
            if not data.get("has_more") or not data.get("next_cursor"):
                break
            cursor = data["next_cursor"]
    with _reads_lock:
        _reads_cache["data"] = all_reads
        _reads_cache["expires_at"] = time.time() + CACHE_TTL
    return all_reads


def _check_page(page: int, page_size: int):
    if page < 1:
        raise ValueError(f"page must be 1 or more, got {page}")
    if not 1 <= page_size <= MAX_PAGE_SIZE:
        raise ValueError(f"page_size must be between 1 and {MAX_PAGE_SIZE}, got {page_size}")


def _paginate(reads: list[dict], page: int, page_size: int) -> dict:
    """One page of reads in compact format, with the totals."""
    total = len(reads)
    start = (page - 1) * page_size
    end = start + page_size
    page_reads = [_compact_read(r) for r in reads[start:end]]
    return {
        "reads": page_reads,
        "page": page,
        "page_size": page_size,
        "total": total,
        "total_pages": (total + page_size - 1) // page_size,
    }


@mcp.tool(annotations=READ_ONLY)
def list_reads(page_size: int = 10, page: int = 1) -> dict:
    """List documents/books in the library (paginated, compact).

    Args:
        page_size: Number of books per page, from 1 to 100 (default: 10)
        page: Page number starting from 1 (default: 1)
    """
    _check_page(page, page_size)
    return _paginate(_fetch_all_reads(), page, page_size)


def _fold(text: str | None) -> str:
    """Text without case, accents or repeated spaces, for comparison."""
    decomposed = unicodedata.normalize("NFKD", text or "")
    plain = "".join(ch for ch in decomposed if not unicodedata.combining(ch))
    return " ".join(plain.casefold().split())


def _matches_language(language: str | None, wanted: str) -> bool:
    """Whether the language is the wanted one, or a regional variant of it ("pt" matches "pt-BR")."""
    language = (language or "").lower().replace("_", "-")
    wanted = wanted.lower().replace("_", "-")
    return language == wanted or language.startswith(f"{wanted}-")


def _listening_status(read: dict) -> str:
    if _compact_read(read)["finished"]:
        return "finished"
    return "in_progress" if read.get("last_listened_char_offset") else "not_started"


@mcp.tool(annotations=READ_ONLY)
def search_reads(
    query: str = "",
    author: str = "",
    language: str = "",
    status: str = "any",
    page: int = 1,
    page_size: int = 10,
) -> dict:
    """Find books in the library by title, author, language or listening status (paginated, compact).

    Only books that match every given filter are returned. Case and accents are ignored.

    Args:
        query: Words to look for in the title and author; all of them must appear, in any order
        author: Text to look for in the author only
        language: Language code; "pt" also matches "pt-BR", but "pt-BR" does not match "pt"
        status: any, not_started, in_progress or finished (default: any)
        page: Page number starting from 1 (default: 1)
        page_size: Number of books per page, from 1 to 100 (default: 10)
    """
    if status not in STATUSES:
        raise ValueError(f"Invalid status {status!r}. Valid values: {', '.join(STATUSES)}")
    _check_page(page, page_size)

    words = _fold(query).split()
    author = _fold(author)
    language = language.strip()

    matches = []
    for read in _fetch_all_reads():
        read_author = _fold(read.get("author"))
        text = f"{_fold(read.get('title'))}\n{read_author}"
        if not all(word in text for word in words) or author not in read_author:
            continue
        if language and not _matches_language(read.get("language"), language):
            continue
        if status != "any" and _listening_status(read) != status:
            continue
        matches.append(read)
    return _paginate(matches, page, page_size)


@mcp.tool(annotations=READ_ONLY)
def list_all_reads(limit: int = 500, offset: int = 0) -> dict:
    """List the whole library with a few fields per book (read_id, title, author, progress, finished).

    The result can be very long. To find books, use search_reads instead. Use this only when every book is
    needed. To continue, call again with offset=next_offset, which is null at the end of the library.

    Args:
        limit: Maximum number of books to return, 1 or more (default: 500)
        offset: Number of books to skip (default: 0)
    """
    if limit < 1:
        raise ValueError(f"limit must be 1 or more, got {limit}")
    if offset < 0:
        raise ValueError(f"offset must be 0 or more, got {offset}")
    all_reads = _fetch_all_reads()
    end = offset + limit
    reads = [_compact_read(read) for read in all_reads[offset:end]]
    return {
        "total": len(all_reads),
        "next_offset": end if end < len(all_reads) else None,
        "reads": [{key: read[key] for key in ("read_id", "title", "author", "progress", "finished")} for read in reads],
    }


@mcp.tool(annotations=READ_ONLY)
def get_read(read_id: str) -> dict:
    """Get details of a specific read (book/document)."""
    with _client() as c:
        r = c.get(f"/v1/reader/reads/{_encode_read_id(read_id)}")
        _check(r)
        return r.json()


@mcp.tool(annotations=DESTRUCTIVE)
def delete_read(read_id: str) -> dict:
    """Delete a read from the library."""
    with _client() as c:
        r = c.delete(f"/v1/reader/reads/{_encode_read_id(read_id)}")
        _check(r)
        _invalidate_cache()
        return r.json()


def _added_at(read: dict) -> int | None:
    """When the read was added. The API may send either field, or neither."""
    return read.get("created_at_unix") or read.get("added_at_unix") or None


def _read_summary(read: dict) -> dict:
    """Fields the user needs to judge a read before it is changed or deleted."""
    char_count = read.get("char_count") or 0
    offset = read.get("last_listened_char_offset") or 0
    return {
        "read_id": read["read_id"],
        "title": read.get("title") or "",
        "author": read.get("author") or "",
        "progress": f"{offset / char_count:.1%}" if char_count else "unknown",
        "completed": bool(read.get("completed_at_unix")),
        "char_count": char_count,
        "added_at": _added_at(read),
    }


def _keep_order(read: dict) -> tuple:
    """Sort key that puts the copy to keep first: completed, then most listened, then oldest."""
    added_at = _added_at(read)
    return (
        not read.get("completed_at_unix"),
        -(read.get("last_listened_char_offset") or 0),
        added_at is None,  # unknown age goes last
        added_at or 0,
    )


def _find_duplicates(reads: list[dict]) -> tuple[list[list[dict]], list[dict]]:
    """Returns (groups of duplicates, each with the copy to keep first; other reads that share a title)."""
    # A read listed twice (e.g. the library changed between two pages) is not a duplicate of itself
    unique = {read["read_id"]: read for read in reads}

    by_title: dict[str, list[dict]] = {}
    for read in unique.values():
        title = (read.get("title") or "").strip().casefold()
        if title:
            by_title.setdefault(title, []).append(read)

    groups = []
    same_title = []
    for copies in by_title.values():
        by_content: dict[tuple, list[dict]] = {}
        remaining = []  # what is left with this title after the duplicates are deleted
        for read in copies:
            if read.get("char_count"):
                by_content.setdefault((read.get("author") or "", read["char_count"]), []).append(read)
            else:
                remaining.append(read)
        for matches in by_content.values():
            matches = sorted(matches, key=_keep_order)
            remaining.append(matches[0])
            if len(matches) > 1:
                groups.append(matches)
        if len(remaining) > 1:
            same_title.extend(remaining)
    return groups, same_title


@mcp.tool(annotations=DESTRUCTIVE)
def deduplicate(confirm: bool = False, read_ids: list[str] | None = None) -> dict:
    """Find duplicate reads and, only with confirm=True and read_ids, delete the extra copies from the library.

    Always call it without confirm first: that deletes nothing and returns a preview. Show the preview to
    the user, and call again with confirm=True only after the user has approved it, passing in read_ids the
    ids from the preview's "delete" entries that the user approved. No other read is deleted.

    The library is checked again before deleting. Approved ids that are not extra copies any more are left
    alone and listed in not_deleted with the reason.

    Duplicates have the same title, author and size. The copy with the most listening progress is kept, or
    the oldest one if they are tied. Reads that only share the title are never deleted: they are listed in
    same_title_not_deleted, so the user can decide and use delete_read.

    Args:
        confirm: Delete the copies in read_ids, after checking the library again (default: False, preview only)
        read_ids: IDs the user approved for deletion, from the "delete" entries of the preview
    """
    if confirm and not read_ids:
        return {
            "deleted": 0,
            "note": (
                "Nothing was deleted: confirm=True needs read_ids. Call deduplicate without confirm, show the "
                "preview to the user, and pass the ids from its \"delete\" entries that the user approved."
            ),
        }

    if confirm:
        _invalidate_cache()
    reads = _fetch_all_reads()
    groups, same_title = _find_duplicates(reads)
    others = [_read_summary(read) for read in same_title]

    if not confirm:
        count = sum(len(group) - 1 for group in groups)
        return {
            "preview": True,
            "to_delete": count,
            "duplicates": [
                {"keep": _read_summary(group[0]), "delete": [_read_summary(read) for read in group[1:]]}
                for group in groups
            ],
            "same_title_not_deleted": others,
            "note": (
                "Nothing was deleted. Show this list to the user, and call deduplicate again with "
                "confirm=True only after the user has approved it, with read_ids set to the ids under \"delete\" "
                "that the user approved."
                if count else "Nothing was deleted. There are no duplicates to delete."
            ),
        }

    approved = set(read_ids)
    extra_ids = {dup["read_id"] for group in groups for dup in group[1:]}
    kept_ids = {group[0]["read_id"] for group in groups}
    titles = {read["read_id"]: read.get("title") or "" for read in reads}
    not_deleted = []
    for read_id in dict.fromkeys(read_ids):
        if read_id in extra_ids:
            continue
        if read_id in kept_ids:
            reason = "It is now the copy to keep"
        elif read_id in titles:
            reason = "It is no longer a duplicate"
        else:
            reason = "It is not in the library"
        not_deleted.append({"title": titles.get(read_id, ""), "read_id": read_id, "reason": reason})

    deleted = []
    already_gone = []
    failed = []
    kept = []
    for group in groups:
        to_delete = [dup for dup in group[1:] if dup["read_id"] in approved]
        if to_delete:
            kept.append(_read_summary(group[0]))
        for dup in to_delete:
            item = {"title": dup["title"], "read_id": dup["read_id"]}
            try:
                with _client() as c:
                    r = c.delete(f"/v1/reader/reads/{_encode_read_id(dup['read_id'])}")
                if r.status_code == 404:
                    already_gone.append(item)
                else:
                    _check(r)
                    deleted.append(item)
            except Exception as e:
                failed.append({**item, "error": str(e) or repr(e)})
            time.sleep(0.5)

    if kept:
        _invalidate_cache()
    return {
        "deleted": len(deleted),
        "items": deleted,
        "kept": kept,
        "not_deleted": not_deleted,
        "already_gone": already_gone,
        "failed": failed,
        "same_title_not_deleted": others,
    }


@mcp.tool(annotations=WRITE)
def update_progress(read_id: str, char_offset: int) -> dict:
    """Update listening progress for a read."""
    with _client() as c:
        r = c.patch(
            f"/v1/reader/reads/{_encode_read_id(read_id)}",
            json={"last_listened_char_offset": char_offset},
        )
        _check(r)
        _invalidate_cache()
        return r.json()


@mcp.tool(annotations=WRITE)
def mark_almost_finished(
    threshold: float = 0.97, confirm: bool = False, read_ids: list[str] | None = None
) -> dict:
    """Find books at 97-99% progress (not yet marked completed) and, only with confirm=True and read_ids, mark them as finished by setting offset to char_count.

    Always call it without confirm first: that changes nothing and returns a preview. Show the preview to
    the user, and call again with confirm=True only after the user has approved it, passing in read_ids the
    ids from the preview's "items" that the user approved. No other book is marked.

    The library is checked again before marking. Approved ids that do not qualify any more are left alone
    and listed in not_marked with the reason.

    Args:
        threshold: Minimum progress ratio to consider as "almost finished" (default: 0.97)
        confirm: Mark the books in read_ids, after checking the library again (default: False, preview only)
        read_ids: IDs the user approved, from the "items" of the preview
    """  # noqa: E501 - the text is what clients receive, so the long line stays as it is
    if confirm and not read_ids:
        return {
            "marked_completed": 0,
            "note": (
                "Nothing was changed: confirm=True needs read_ids. Call mark_almost_finished without confirm, show "
                "the preview to the user, and pass the ids from its \"items\" that the user approved."
            ),
        }

    if confirm:
        _invalidate_cache()

    reads = {read["read_id"]: read for read in _fetch_all_reads()}
    almost_finished = {}
    for read_id, read in reads.items():
        char_count = read.get("char_count") or 0
        offset = read.get("last_listened_char_offset") or 0
        if not char_count or read.get("completed_at_unix"):
            continue
        if threshold <= offset / char_count < 1.0:
            almost_finished[read_id] = read

    if not confirm:
        return {
            "preview": True,
            "to_mark": len(almost_finished),
            "items": [_read_summary(read) for read in almost_finished.values()],
            "note": (
                "Nothing was changed. Show this list to the user, and call mark_almost_finished again with "
                "confirm=True and the same threshold only after the user has approved it, with read_ids set to "
                "the ids under \"items\" that the user approved."
                if almost_finished else "Nothing was changed. There are no books to mark."
            ),
        }

    marked = []
    not_marked = []
    failed = []
    for read_id in dict.fromkeys(read_ids):
        read = reads.get(read_id)
        if read is None:
            not_marked.append({"title": "", "read_id": read_id, "reason": "It is not in the library"})
            continue
        summary = _read_summary(read)
        item = {"title": summary["title"], "read_id": read_id, "progress": summary["progress"]}
        if read_id not in almost_finished:
            if read.get("completed_at_unix"):
                reason = "It is already finished"
            elif not read.get("char_count"):
                reason = "Its size is unknown"
            elif (read.get("last_listened_char_offset") or 0) >= read["char_count"]:
                reason = "It is already finished"
            else:
                reason = f"Its progress is below the threshold ({threshold})"
            not_marked.append({**item, "reason": reason})
            continue
        try:
            with _client() as c:
                r = c.patch(
                    f"/v1/reader/reads/{_encode_read_id(read_id)}",
                    json={"last_listened_char_offset": read["char_count"]},
                )
                _check(r)
            marked.append(item)
        except Exception as e:
            failed.append({**item, "error": str(e) or repr(e)})
        time.sleep(0.5)

    if marked or failed:
        _invalidate_cache()
    return {"marked_completed": len(marked), "items": marked, "not_marked": not_marked, "failed": failed}
