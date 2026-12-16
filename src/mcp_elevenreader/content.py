"""The text of a read: HTML to text, pagination and a small cache."""

import threading
import time
from html.parser import HTMLParser

from mcp_elevenreader.app import READ_ONLY, mcp
from mcp_elevenreader.client import _check, _client, _encode_read_id

_content_cache: dict[str, dict] = {}  # read_id -> html, text (None until needed) and expires_at
_content_lock = threading.Lock()
CONTENT_CACHE_TTL = 300  # seconds
CONTENT_CACHE_SIZE = 3  # documents
MAX_CONTENT_LIMIT = 100_000  # characters per page

BLOCK_TAGS = {
    "address", "article", "aside", "blockquote", "body", "caption", "dd", "details", "dialog", "div", "dl", "dt",
    "fieldset", "figcaption", "figure", "footer", "form", "h1", "h2", "h3", "h4", "h5", "h6", "header", "hr",
    "li", "main", "nav", "ol", "p", "pre", "section", "summary", "table", "tbody", "tfoot", "thead", "tr", "ul",
}
DROPPED_TAGS = {"head", "script", "style", "title"}
HEAD_TAGS = {"base", "link", "meta", "noscript", "script", "style", "template", "title"}


class _TextExtractor(HTMLParser):
    """Collects the readable text of an HTML document in self.parts."""

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.parts: list[str] = []
        self._newlines = 0  # line breaks due before the next text (2 = new paragraph)
        self._space = False  # a space is due before the next text
        self._dropping = None  # tag whose content is being dropped
        self._pre = 0  # depth of open <pre> tags
        self._pre_start = False  # the first line break inside <pre> is not content

    def handle_starttag(self, tag, attrs):
        if self._dropping == "head" and tag not in HEAD_TAGS:
            self._dropping = None  # </head> is optional: the first body element closes it
        if self._dropping:
            return
        if tag in DROPPED_TAGS:
            self._dropping = tag
        elif tag == "br":
            if self._pre:
                self._emit("\n")
            else:
                self._newlines = min(self._newlines + 1, 2)
        elif tag in BLOCK_TAGS:
            self._newlines = 2
        elif tag in ("td", "th"):
            self._space = True
        if tag == "pre":
            self._pre += 1
            self._pre_start = True

    def handle_endtag(self, tag):
        if self._dropping:
            if tag == self._dropping:
                self._dropping = None
            return
        if tag == "pre" and self._pre:
            self._pre -= 1
            if self.parts:
                self.parts[-1] = self.parts[-1].rstrip("\n")
        if tag in BLOCK_TAGS:
            self._newlines = 2

    def handle_data(self, data):
        if self._dropping:
            return
        if self._pre:
            if self._pre_start:
                data = data.removeprefix("\n")
                self._pre_start = False
            if data:
                self._emit(data)
            return
        words = data.split()
        if data[:1].isspace():
            self._space = True
        if words:
            self._emit(" ".join(words))
            self._space = data[-1].isspace()

    def _emit(self, text: str):
        if self.parts:  # nothing is due before the first text
            self.parts.append("\n" * self._newlines or " " * self._space)
        self.parts.append(text)
        self._newlines = 0
        self._space = False


def _html_to_text(html: str) -> str:
    parser = _TextExtractor()
    parser.feed(html.replace("\r\n", "\n").replace("\r", "\n"))
    parser.close()
    return "".join(parser.parts)


def _text_page_end(text: str, offset: int, limit: int) -> int:
    """Where to end a page: after a paragraph or a word if possible, always past offset."""
    end = offset + limit
    if end >= len(text):
        return len(text)
    paragraph = text.rfind("\n\n", offset, end)
    if paragraph != -1 and paragraph + 2 - offset >= limit / 2:  # earlier than that, the page would be too short
        return paragraph + 2
    for i in range(end - 1, offset - 1, -1):
        if text[i].isspace():
            return i + 1
    return end  # a single word longer than the page


def _fetch_content(read_id: str) -> dict:
    """Cache entry with the HTML of a read, downloaded if it is missing or older than 5 minutes."""
    with _content_lock:
        entry = _content_cache.get(read_id)
        if entry and entry["expires_at"] > time.time():
            return entry
    with _client() as c:
        r = c.get(
            f"/v1/reader/reads/{_encode_read_id(read_id)}/simple-html",
            params={"make_pageable": "false"},
        )
        _check(r)
    entry = {"html": r.text, "text": None, "expires_at": time.time() + CONTENT_CACHE_TTL}
    with _content_lock:
        _content_cache.pop(read_id, None)  # so that it goes back in as the newest
        _content_cache[read_id] = entry
        while len(_content_cache) > CONTENT_CACHE_SIZE:
            del _content_cache[next(iter(_content_cache))]
    return entry


@mcp.tool(annotations=READ_ONLY)
def get_read_content(read_id: str, offset: int = 0, limit: int = 20000, format: str = "text") -> dict:
    """Get the content of a read, one page at a time. To continue, call again with offset=next_offset.

    next_offset is null on the last page. Offsets count characters of the returned format, so an offset
    from "text" is not valid for "html". They are not the listening position used by update_progress: it
    has not been verified that the two match, so do not pass one as the other.

    Args:
        read_id: ID of the read
        offset: Character to start from (default: 0)
        limit: Maximum characters to return, from 1 to 100000 (default: 20000)
        format: "text" for plain text, or "html" for the original HTML (default: text)
    """
    if format not in ("text", "html"):
        raise ValueError(f"Invalid format {format!r}. Valid values: text, html")
    if offset < 0:
        raise ValueError(f"offset must be 0 or more, got {offset}")
    if not 1 <= limit <= MAX_CONTENT_LIMIT:
        raise ValueError(f"limit must be between 1 and {MAX_CONTENT_LIMIT}, got {limit}")

    entry = _fetch_content(read_id)
    if format == "html":
        document = entry["html"]
        end = min(offset + limit, len(document))
    else:
        if entry["text"] is None:
            entry["text"] = _html_to_text(entry["html"])
        document = entry["text"]
        end = _text_page_end(document, offset, limit)
    return {
        "read_id": read_id,
        "format": format,
        "content": document[offset:end],
        "offset": offset,
        "total_chars": len(document),
        "next_offset": end if end < len(document) else None,
    }
