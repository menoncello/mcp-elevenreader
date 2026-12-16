import io
import os
import json
import time
import uuid
import threading
import unicodedata
from contextlib import contextmanager
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import quote

import httpx
from mcp.server.fastmcp import FastMCP
from mcp.types import ToolAnnotations

mcp = FastMCP(
    "elevenreader",
    instructions="""
    MCP server for ElevenReader (ElevenLabs text-to-speech reader).

    Key workflows:
    - Find a book: search_reads (by title, author, language or status). Do not use list_all_reads for this
    - Browse library: list_reads (paginated), or list_all_reads when every book is needed at once
    - Get details / content: get_read, get_read_content (paginated, continue from next_offset)
    - Add content: add_url (web article), add_document (epub/pdf file), add_directory (bulk upload)
    - Monitor bulk upload: upload_status
    - Continue a bulk upload that was interrupted: resume_upload
    - Manage library: delete_read, deduplicate, mark_almost_finished
    - Voices & config: list_voices, get_voice, get_config, update_config
    - Account: get_customer (subscription/credits)
    - Collections & bookmarks: get_collections, get_bookmarks
    - Progress: update_progress

    Requires ELEVEN_REFRESH_TOKEN env var (Firebase refresh token from elevenreader.io).
    """,
)

BASE_URL = "https://api.elevenlabs.io"
FIREBASE_KEY = "AIzaSyDSJy4Xs8dz8NNlAImw1CKWbWl23JTf-F0"
UPLOAD_DELAY = 3  # seconds between uploads
MAX_RETRIES = 3
HEARTBEAT_INTERVAL = 30  # seconds between heartbeats while waiting or sending a file
HEARTBEAT_STALE = 180  # older than this, a "running" batch counts as interrupted

# Hints for the client, which may use them to decide when to ask the user
READ_ONLY = ToolAnnotations(readOnlyHint=True)
WRITE = ToolAnnotations(readOnlyHint=False, destructiveHint=False)
DESTRUCTIVE = ToolAnnotations(readOnlyHint=False, destructiveHint=True)


def _default_state_file() -> Path:
    """Per-user location, shared by every server process of the user."""
    state_dir = os.environ.get("ELEVENREADER_STATE_DIR")
    if state_dir:
        return Path(state_dir).expanduser() / "upload_state.json"
    xdg = os.environ.get("XDG_STATE_HOME")
    base = Path(xdg) if xdg else Path.home() / ".local" / "state"
    return base / "mcp-elevenreader" / "upload_state.json"


STATE_FILE = _default_state_file()

_token_cache = {"access_token": None, "expires_at": 0}
_token_lock = threading.Lock()
_upload_thread: threading.Thread | None = None
_upload_pause = threading.Event()
_upload_pause.set()  # not paused initially
_upload_start_lock = threading.Lock()
_priority_uploads = 0  # add_url/add_document calls in progress
_priority_lock = threading.Lock()


# --- Auth ---

def _get_access_token() -> str:
    refresh_token = os.environ.get("ELEVEN_REFRESH_TOKEN")
    if not refresh_token:
        raise RuntimeError("ELEVEN_REFRESH_TOKEN env var is not set")

    with _token_lock:
        if _token_cache["access_token"] and _token_cache["expires_at"] > time.time() + 60:
            return _token_cache["access_token"]

        r = httpx.post(
            f"https://securetoken.googleapis.com/v1/token?key={FIREBASE_KEY}",
            data={"grant_type": "refresh_token", "refresh_token": refresh_token},
        )
        r.raise_for_status()
        resp = r.json()

        _token_cache["access_token"] = resp["id_token"]
        _token_cache["expires_at"] = time.time() + int(resp["expires_in"])
        return _token_cache["access_token"]


def _client() -> httpx.Client:
    return httpx.Client(
        base_url=BASE_URL,
        headers={"Authorization": f"Bearer {_get_access_token()}"},
        timeout=60,
    )


def _encode_read_id(read_id: str) -> str:
    return quote(read_id, safe="")


# --- Upload queue ---

class _UploadTakenOver(Exception):
    """Another process has taken over the batch this worker was uploading."""


def _load_state() -> dict:
    try:
        state = json.loads(STATE_FILE.read_text(encoding="utf-8"))
        if not isinstance(state, dict):
            raise ValueError("not a JSON object")
        return state
    except FileNotFoundError:
        return {}
    except ValueError:
        # Keep the damaged file: its pending list may be recoverable by hand
        try:
            os.replace(STATE_FILE, STATE_FILE.with_name(f"{STATE_FILE.name}.corrupt-{time.time_ns()}"))
        except FileNotFoundError:
            pass  # another process has already moved it
        return {}


def _corrupt_note() -> str:
    """Mention state files set aside as corrupt, if any."""
    backups = sorted(STATE_FILE.parent.glob(f"{STATE_FILE.name}.corrupt-*"))
    return f"A damaged state file was set aside at {backups[-1]}." if backups else ""


def _save_state(state: dict):
    """Write atomically, since other threads and processes read the file at any time."""
    STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
    tmp = STATE_FILE.with_name(f"{STATE_FILE.name}.{uuid.uuid4().hex}.tmp")
    try:
        tmp.write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8")
        for attempt in range(5):
            try:
                os.replace(tmp, STATE_FILE)
                break
            except PermissionError:  # on Windows, while another process is reading the file
                if attempt == 4:
                    raise
                time.sleep(0.1)
    finally:
        tmp.unlink(missing_ok=True)


def _save_progress(state: dict):
    """Save the worker's state with a fresh heartbeat, unless another run owns the file now."""
    on_disk = _load_state()
    if on_disk and on_disk.get("run_id") != state.get("run_id"):
        raise _UploadTakenOver()
    finished = len(state.get("uploaded", [])) + len(state.get("failed", []))
    state["progress"] = f"{finished}/{state.get('total', finished + len(state.get('pending', [])))}"
    state["heartbeat"] = time.time()
    _save_state(state)


def _worker_alive() -> bool:
    return _upload_thread is not None and _upload_thread.is_alive()


def _batch_status(state: dict) -> str | None:
    """Status of the batch, telling a live "running" from one whose process is gone."""
    status = state.get("status")
    if status == "running":
        heartbeat = state.get("heartbeat")
        fresh = isinstance(heartbeat, (int, float)) and abs(time.time() - heartbeat) <= HEARTBEAT_STALE
        if _worker_alive() or fresh:
            return "running"
        status = "interrupted"
    if status == "interrupted" and not state.get("pending"):
        return "done"  # stopped after the last file, nothing left to resume
    return status


class _HeartbeatFile(io.FileIO):
    """File that keeps the heartbeat fresh while being sent: a big one can take longer than HEARTBEAT_STALE."""

    def __init__(self, path: str, state: dict):
        super().__init__(path, "rb")
        self._state = state
        self._next_beat = time.monotonic() + HEARTBEAT_INTERVAL

    def read(self, size=-1):
        if time.monotonic() >= self._next_beat:
            _save_progress(self._state)
            self._next_beat = time.monotonic() + HEARTBEAT_INTERVAL
        return super().read(size)


def _upload_file(file_path: str, state: dict) -> tuple[dict | None, str | None]:
    """Upload one file with retries. Returns (uploaded entry, None) or (None, error)."""
    name = Path(file_path).name
    if not Path(file_path).is_file():
        return None, f"File not found (moved or deleted?): {file_path}"

    error = None
    for attempt in range(MAX_RETRIES):
        _save_progress(state)
        try:
            with _client() as c, _HeartbeatFile(file_path, state) as f:
                # Streamed so the status is known before the body is read: once the
                # upload is accepted, a bad body must not lead to a second upload
                with c.stream("POST", "/v1/reader/reads/add/v2", files={"from_document": (name, f)}) as r:
                    if r.status_code != 429:
                        r.raise_for_status()
                        try:
                            r.read()
                            return {"file": name, "read_id": r.json()["read_id"]}, None
                        except Exception as e:
                            return {
                                "file": name,
                                "read_id": None,
                                "note": f"Uploaded, but the response could not be read: {e!r}",
                            }, None
            error = f"Rate limited by the API (HTTP 429), gave up after {MAX_RETRIES} attempts"
            time.sleep(UPLOAD_DELAY * (attempt + 2))
        except _UploadTakenOver:
            raise
        except Exception as e:
            error = str(e) or repr(e)
    return None, error


def _upload_worker(run_id: str | None = None):
    state = _load_state()
    if state.get("status") != "running" or (run_id and state.get("run_id") != run_id):
        return

    try:
        pending = state.setdefault("pending", [])
        while pending:
            while not _upload_pause.wait(HEARTBEAT_INTERVAL):  # block if paused by priority upload
                _save_progress(state)

            uploaded, error = _upload_file(pending[0], state)
            if uploaded:
                state.setdefault("uploaded", []).append(uploaded)
                _invalidate_cache()
            else:
                state.setdefault("failed", []).append({"file": Path(pending[0]).name, "error": error})
            pending.pop(0)
            _save_progress(state)
            time.sleep(UPLOAD_DELAY)

        state["status"] = "done"
        _save_progress(state)
    except _UploadTakenOver:
        pass  # the file belongs to the other run now, leave it alone
    except Exception as e:
        state["status"] = "interrupted"
        state["error"] = f"Upload stopped unexpectedly: {e!r}"
        try:
            _save_progress(state)
        except Exception:
            pass  # cannot write; the heartbeat goes stale and the batch shows as interrupted


def _start_worker(state: dict):
    """Claim the state file for a new run and start uploading its pending files."""
    global _upload_thread
    state["status"] = "running"
    state["run_id"] = uuid.uuid4().hex
    state["heartbeat"] = time.time()
    state.pop("error", None)
    _save_state(state)
    _upload_thread = threading.Thread(target=_upload_worker, args=(state["run_id"],), daemon=True)
    _upload_thread.start()


def _active_message(state: dict) -> str | None:
    """Refusal message if a batch is being uploaded by this or another process."""
    if _worker_alive() or _batch_status(state) == "running":
        return "Upload already in progress. Use upload_status to check progress."
    return None


def _add_directory_refusal(discard_pending: bool) -> str | None:
    state = _load_state()
    active = _active_message(state)
    if active:
        return active
    if _batch_status(state) == "interrupted" and not discard_pending:
        return (
            f"An interrupted upload still has {len(state['pending'])} pending files. "
            "Use resume_upload to continue it, or call add_directory with discard_pending=True to drop them."
        )
    return None


@contextmanager
def _priority_upload():
    """Hold the upload queue until every add_url/add_document in progress has finished."""
    global _priority_uploads
    with _priority_lock:
        _priority_uploads += 1
        _upload_pause.clear()
    try:
        yield
    finally:
        with _priority_lock:
            _priority_uploads -= 1
            if _priority_uploads == 0:
                _upload_pause.set()


# --- Tools ---

@mcp.tool(annotations=DESTRUCTIVE)
def add_directory(dir_path: str, extensions: str = ".epub,.pdf", discard_pending: bool = False) -> str:
    """Upload all books from a directory (and subdirectories). Files are sorted by name so parts (ч1, ч2) stay together.

    Refuses to start while another upload is running, or while an interrupted one still has pending files.

    Args:
        dir_path: Path to directory with books
        extensions: Comma-separated file extensions to upload (default: .epub,.pdf)
        discard_pending: Drop the pending files of an interrupted upload and start this one (default: False)
    """
    # Absolute, because resume_upload may run in a process with another working directory
    root = Path(os.path.abspath(Path(dir_path).expanduser()))
    if not root.exists():
        return f"Error: directory not found: {root}"
    if not root.is_dir():
        return f"Error: not a directory: {root}"

    exts = {"." + e.strip().lower().lstrip(".") for e in extensions.split(",") if e.strip(" .")}

    with _upload_start_lock:
        refusal = _add_directory_refusal(discard_pending)
        if refusal:
            return refusal

        files = sorted(
            str(f) for f in root.rglob("*") if f.suffix.lower() in exts and not f.name.startswith(".")
        )
        if not files:
            return f"No matching files found in {root} (extensions: {', '.join(sorted(exts)) or 'none given'})."

        # Deduplicate: skip files already in library (another process may have just added some)
        _invalidate_cache()
        existing_titles = {read["title"] for read in _fetch_all_reads()}
        files = [f for f in files if not _matches_title(f, existing_titles)]

        if not files:
            return "All files already uploaded."

        # Another process may have started a batch while the library was being fetched
        refusal = _add_directory_refusal(discard_pending)
        if refusal:
            return refusal

        _start_worker({
            "dir": str(root),
            "total": len(files),
            "progress": f"0/{len(files)}",
            "pending": files,
            "uploaded": [],
            "failed": [],
            "started_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        })

    return f"Started uploading {len(files)} files from {dir_path}. Use upload_status to check progress."


def _matches_title(file_path: str, titles) -> bool:
    """Whether a file is in the library, judging by its name with or without extension."""
    return Path(file_path).stem in titles or Path(file_path).name in titles


def _skip_already_in_library(state: dict) -> int:
    """Move pending files that are already in the library to "uploaded". Returns how many."""
    # Reads this batch is known to have created belong to other files with the same name
    known = {u.get("read_id") for u in state.get("uploaded", [])}
    reads = [read for read in _fetch_all_reads() if read["read_id"] not in known]
    pending = []
    for file_path in state["pending"]:
        match = next((read for read in reads if _matches_title(file_path, [read["title"]])), None)
        if match is None:
            pending.append(file_path)
            continue
        reads.remove(match)
        state.setdefault("uploaded", []).append(
            {"file": Path(file_path).name, "read_id": match["read_id"], "note": "Already in library, skipped on resume"}
        )
    skipped = len(state["pending"]) - len(pending)
    state["pending"] = pending
    return skipped


@mcp.tool(annotations=WRITE)
def resume_upload() -> str:
    """Continue the pending files of a directory upload that was interrupted (e.g. the server was restarted).

    The file being sent when the server stopped may have been uploaded already. Pending files whose name
    matches a title in the library are skipped, as in add_directory. If the library shows that file under
    a different title, it is uploaded again.
    """
    with _upload_start_lock:
        state = _load_state()
        active = _active_message(state)
        if active:
            return active
        if _batch_status(state) != "interrupted":
            note = "" if state else _corrupt_note()
            return f"Nothing to resume: there are no pending files. {note}".strip()

        _invalidate_cache()
        skipped = _skip_already_in_library(state)

        # Another process may have changed the batch while the library was being fetched
        current = _load_state()
        if _active_message(current) or current.get("run_id") != state.get("run_id"):
            return "Another process has just started an upload. Use upload_status to check progress."

        note = f" Skipped {skipped} already in the library." if skipped else ""
        count = len(state["pending"])
        _start_worker(state)  # with nothing left, it just marks the batch as done

    if not count:
        return f"Nothing left to upload.{note}"
    return f"Resumed uploading {count} files.{note} Use upload_status to check progress."


@mcp.tool(annotations=READ_ONLY)
def upload_status() -> dict:
    """Check the status of a background directory upload. "interrupted" means it stopped with files still pending."""
    state = _load_state()
    if not state:
        result = {"status": "no upload in progress"}
        if _corrupt_note():
            result["note"] = _corrupt_note()
        return result
    status = _batch_status(state)
    result = {
        "status": status,
        "progress": state.get("progress"),
        "total": state.get("total"),
        "uploaded": len(state.get("uploaded", [])),
        "failed": len(state.get("failed", [])),
        "pending": len(state.get("pending", [])),
        "last_uploaded": state.get("uploaded", [])[-3:] if state.get("uploaded") else [],
        "last_failed": state.get("failed", [])[-3:] if state.get("failed") else [],
    }
    if state.get("error"):
        result["error"] = state["error"]
    if status == "interrupted":
        result["hint"] = "The upload stopped before finishing. Use resume_upload to continue with the pending files."
    return result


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


_reads_cache = {"data": None, "expires_at": 0}
_reads_lock = threading.Lock()
CACHE_TTL = 60  # seconds
MAX_PAGE_SIZE = 100
STATUSES = ("any", "not_started", "in_progress", "finished")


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
            r.raise_for_status()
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
def list_all_reads() -> dict:
    """Get full reading history — all books in compact format (title, author, progress, language)."""
    all_reads = _fetch_all_reads()
    return {
        "total": len(all_reads),
        "reads": [_compact_read(r) for r in all_reads],
    }


@mcp.tool(annotations=READ_ONLY)
def get_read(read_id: str) -> dict:
    """Get details of a specific read (book/document)."""
    with _client() as c:
        r = c.get(f"/v1/reader/reads/{_encode_read_id(read_id)}")
        r.raise_for_status()
        return r.json()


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
        r.raise_for_status()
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


@mcp.tool(annotations=WRITE)
def add_url(url: str) -> dict:
    """Add a URL to the library for text-to-speech reading."""
    with _priority_upload():
        with _client() as c:
            r = c.post("/v1/reader/reads/add/v2", data={"from_url": url})
            r.raise_for_status()
            _invalidate_cache()
            return r.json()


@mcp.tool(annotations=WRITE)
def add_document(file_path: str) -> dict:
    """Upload a document (epub, pdf) to the library."""
    with _priority_upload():
        with _client() as c:
            with open(file_path, "rb") as f:
                r = c.post(
                    "/v1/reader/reads/add/v2",
                    files={"from_document": (os.path.basename(file_path), f)},
                )
                r.raise_for_status()
                _invalidate_cache()
                return r.json()


@mcp.tool(annotations=DESTRUCTIVE)
def delete_read(read_id: str) -> dict:
    """Delete a read from the library."""
    with _client() as c:
        r = c.delete(f"/v1/reader/reads/{_encode_read_id(read_id)}")
        r.raise_for_status()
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
                    r.raise_for_status()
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


@mcp.tool(annotations=READ_ONLY)
def list_voices() -> dict:
    """List available voices for reading."""
    with _client() as c:
        r = c.get("/v1/reader/voices")
        r.raise_for_status()
        return r.json()


@mcp.tool(annotations=READ_ONLY)
def get_voice(voice_id: str) -> dict:
    """Get details of a specific voice."""
    with _client() as c:
        r = c.get(f"/v1/reader/voices/{voice_id}")
        r.raise_for_status()
        return r.json()


@mcp.tool(annotations=READ_ONLY)
def get_config() -> dict:
    """Get user config (default voice, speed, font size, etc.)."""
    with _client() as c:
        r = c.get("/v1/reader/user_config")
        r.raise_for_status()
        return r.json()


@mcp.tool(annotations=WRITE)
def update_config(
    default_voice_id: str | None = None,
    playback_speed_rate: float | None = None,
) -> dict:
    """Update user config (voice, playback speed)."""
    body = {}
    if default_voice_id:
        body["default_voice_id"] = default_voice_id
    if playback_speed_rate:
        body["playback_speed_rate"] = playback_speed_rate
    with _client() as c:
        r = c.post("/v1/reader/user_config", json=body)
        r.raise_for_status()
        return r.json()


@mcp.tool(annotations=READ_ONLY)
def get_customer() -> dict:
    """Get subscription info: plan, credits, billing."""
    with _client() as c:
        r = c.get("/v1/reader/customer")
        r.raise_for_status()
        return r.json()


@mcp.tool(annotations=READ_ONLY)
def get_collections() -> dict:
    """List user collections."""
    with _client() as c:
        r = c.get("/v1/reader/collections")
        r.raise_for_status()
        return r.json()


@mcp.tool(annotations=READ_ONLY)
def get_bookmarks(read_id: str) -> list:
    """Get bookmarks for a specific read."""
    with _client() as c:
        r = c.get(f"/v1/reader/bookmarks/{_encode_read_id(read_id)}")
        r.raise_for_status()
        return r.json()


@mcp.tool(annotations=WRITE)
def update_progress(read_id: str, char_offset: int) -> dict:
    """Update listening progress for a read."""
    with _client() as c:
        r = c.patch(
            f"/v1/reader/reads/{_encode_read_id(read_id)}",
            json={"last_listened_char_offset": char_offset},
        )
        r.raise_for_status()
        _invalidate_cache()
        return r.json()


@mcp.tool(annotations=WRITE)
def mark_almost_finished(threshold: float = 0.97, confirm: bool = False) -> dict:
    """Find books at 97-99% progress (not yet marked completed) and, only with confirm=True, mark them as finished by setting offset to char_count.

    Always call it without confirm first: that changes nothing and returns a preview. Show the preview to
    the user, and call again with confirm=True only after the user has approved it.

    Args:
        threshold: Minimum progress ratio to consider as "almost finished" (default: 0.97)
        confirm: Mark the books, after checking the library again (default: False, preview only)
    """
    if confirm:
        _invalidate_cache()

    almost_finished = []
    for read in _fetch_all_reads():
        char_count = read.get("char_count") or 0
        offset = read.get("last_listened_char_offset") or 0
        if not char_count or read.get("completed_at_unix"):
            continue
        if threshold <= offset / char_count < 1.0:
            almost_finished.append(read)

    if not confirm:
        return {
            "preview": True,
            "to_mark": len(almost_finished),
            "items": [_read_summary(read) for read in almost_finished],
            "note": (
                "Nothing was changed. Show this list to the user, and call mark_almost_finished again with "
                "confirm=True and the same threshold only after the user has approved it."
                if almost_finished else "Nothing was changed. There are no books to mark."
            ),
        }

    marked = []
    failed = []
    for read in almost_finished:
        summary = _read_summary(read)
        item = {"title": summary["title"], "read_id": summary["read_id"], "progress": summary["progress"]}
        try:
            with _client() as c:
                r = c.patch(
                    f"/v1/reader/reads/{_encode_read_id(read['read_id'])}",
                    json={"last_listened_char_offset": read["char_count"]},
                )
                r.raise_for_status()
            marked.append(item)
        except Exception as e:
            failed.append({**item, "error": str(e) or repr(e)})
        time.sleep(0.5)

    if almost_finished:
        _invalidate_cache()
    return {"marked_completed": len(marked), "items": marked, "failed": failed}


def main():
    mcp.run(transport="stdio")


if __name__ == "__main__":
    main()
