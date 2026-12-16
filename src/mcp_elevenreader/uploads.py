"""Adding content: single uploads, and the directory queue with its worker and state file."""

import io
import json
import os
import threading
import time
import uuid
from contextlib import contextmanager
from pathlib import Path

from mcp_elevenreader.app import DESTRUCTIVE, READ_ONLY, WRITE, mcp
from mcp_elevenreader.client import UNAUTHORIZED, UNAUTHORIZED_AGAIN, ApiError, AuthError, _check, _client
from mcp_elevenreader.library import _fetch_all_reads, _invalidate_cache

UPLOAD_DELAY = 3  # seconds between uploads
MAX_RETRIES = 3
HEARTBEAT_INTERVAL = 30  # seconds between heartbeats while waiting or sending a file
HEARTBEAT_STALE = 180  # older than this, a "running" batch counts as interrupted
STOP_WAIT = 5  # seconds to wait for a cancelled worker to stop before refusing to start another


def _default_state_file() -> Path:
    """Per-user location, shared by every server process of the user."""
    state_dir = os.environ.get("ELEVENREADER_STATE_DIR")
    if state_dir:
        return Path(state_dir).expanduser() / "upload_state.json"
    xdg = os.environ.get("XDG_STATE_HOME")
    base = Path(xdg) if xdg else Path.home() / ".local" / "state"
    return base / "mcp-elevenreader" / "upload_state.json"


STATE_FILE = _default_state_file()

_state_lock = threading.RLock()  # held while the state file is checked and then written
_upload_thread: threading.Thread | None = None
_upload_pause = threading.Event()
_upload_pause.set()  # not paused initially
_upload_start_lock = threading.Lock()
_priority_uploads = 0  # add_url/add_document calls in progress
_priority_lock = threading.Lock()


# --- Upload queue ---

class _UploadTakenOver(Exception):
    """The batch this worker was uploading was cancelled, or another process has taken it over."""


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


def _update_progress_text(state: dict):
    finished = len(state.get("uploaded", [])) + len(state.get("failed", []))
    state["progress"] = f"{finished}/{state.get('total', finished + len(state.get('pending', [])))}"


def _save_progress(state: dict):
    """Save the worker's state with a fresh heartbeat, unless another run owns the file now."""
    with _state_lock:
        on_disk = _load_state()
        if on_disk and on_disk.get("run_id") != state.get("run_id"):
            raise _UploadTakenOver()
        _update_progress_text(state)
        state["heartbeat"] = time.time()
        _save_state(state)


def _confirm_stopped(run_id: str | None, state: dict | None = None):
    """Tell a cancelled batch that its worker has stopped, and record the file it was sending, if it finished."""
    with _state_lock:
        on_disk = _load_state()
        if not run_id or on_disk.get("stopping") != run_id:
            return  # the file belongs to another run now, leave it alone
        del on_disk["stopping"]
        if state:
            on_disk.update({key: state.get(key, []) for key in ("pending", "uploaded", "failed")})
            _update_progress_text(on_disk)
        try:
            _save_state(on_disk)
        except OSError:
            pass  # the heartbeat goes stale and the worker counts as stopped


def _worker_alive() -> bool:
    return _upload_thread is not None and _upload_thread.is_alive()


def _heartbeat_fresh(state: dict) -> bool:
    heartbeat = state.get("heartbeat")
    return isinstance(heartbeat, (int, float)) and abs(time.time() - heartbeat) <= HEARTBEAT_STALE


def _batch_status(state: dict) -> str | None:
    """Status of the batch, telling a live "running" from one whose process is gone."""
    status = state.get("status")
    if status == "running":
        if _worker_alive() or _heartbeat_fresh(state):
            return "running"
        status = "interrupted"
    if status in ("interrupted", "cancelled") and not state.get("pending"):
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
    unauthorized = 0
    for attempt in range(MAX_RETRIES):
        _save_progress(state)
        try:
            with _client() as c, _HeartbeatFile(file_path, state) as f:
                # Streamed so the status is known before the body is read: once the
                # upload is accepted, a bad body must not lead to a second upload
                with c.stream("POST", "/v1/reader/reads/add/v2", files={"from_document": (name, f)}) as r:
                    if r.status_code != 429:
                        _check(r)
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
        except (_UploadTakenOver, AuthError):
            raise
        except Exception as e:
            if isinstance(e, ApiError) and e.status == 401:
                unauthorized += 1
                if unauthorized > 1:
                    raise AuthError(str(e).replace(UNAUTHORIZED, UNAUTHORIZED_AGAIN), e.status) from None
            error = str(e) or repr(e)
    return None, error


def _upload_worker(run_id: str | None = None):
    state = _load_state()
    if state.get("status") != "running" or (run_id and state.get("run_id") != run_id):
        _confirm_stopped(run_id)  # it may have been cancelled before this thread started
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
                state.setdefault("failed", []).append(
                    {"file": Path(pending[0]).name, "path": pending[0], "error": error}
                )
            pending.pop(0)
            _save_progress(state)
            time.sleep(UPLOAD_DELAY)

        state["status"] = "done"
        _save_progress(state)
    except _UploadTakenOver:
        _confirm_stopped(state.get("run_id"), state)
    except Exception as e:
        state["status"] = "interrupted"
        if isinstance(e, AuthError):  # the other files would fail too, so they stay pending
            state["error"] = f"Upload stopped: {e}"
        else:
            state["error"] = f"Upload stopped unexpectedly: {e!r}"
        try:
            _save_progress(state)
        except _UploadTakenOver:
            _confirm_stopped(state.get("run_id"), state)
        except Exception:
            pass  # cannot write; the heartbeat goes stale and the batch shows as interrupted


def _start_worker(state: dict):
    """Claim the state file for a new run and start uploading its pending files."""
    global _upload_thread
    state["status"] = "running"
    state["run_id"] = uuid.uuid4().hex
    state["heartbeat"] = time.time()
    state.pop("error", None)
    state.pop("stopping", None)
    _update_progress_text(state)
    with _state_lock:
        _save_state(state)
    _upload_thread = threading.Thread(target=_upload_worker, args=(state["run_id"],), daemon=True)
    _upload_thread.start()


def _still_stopping(state: dict) -> bool:
    """Whether the worker of a batch that is no longer running may still be sending a file."""
    if state.get("status") in (None, "running"):
        return False
    return _worker_alive() or bool(state.get("stopping") and _heartbeat_fresh(state))


def _load_settled_state() -> dict:
    """The state, after giving a worker that was told to stop a few seconds to do it."""
    for _ in range(10):
        if not _still_stopping(_load_state()):
            break
        if _worker_alive():
            _upload_thread.join(STOP_WAIT / 10)
        else:
            time.sleep(STOP_WAIT / 10)  # it is in another process
    return _load_state()


def _active_message(state: dict) -> str | None:
    """Refusal message if a batch is being uploaded by this or another process."""
    if _still_stopping(state):
        return (
            "The previous upload was told to stop, but may still be sending its last file. "
            "Wait a moment and try again."
        )
    if _worker_alive() or _batch_status(state) == "running":
        return "Upload already in progress. Use upload_status to check progress."
    return None


def _add_directory_refusal(discard_pending: bool) -> str | None:
    state = _load_settled_state()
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
    The pending files of a cancelled upload do not block it: they are dropped.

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
            {"file": Path(file_path).name, "read_id": match["read_id"], "note": "Already in library, skipped"}
        )
    skipped = len(state["pending"]) - len(pending)
    state["pending"] = pending
    return skipped


BATCH_CHANGED = "Another process has just started or cancelled an upload. Use upload_status to check progress."


def _restart_batch(state: dict) -> tuple[int, str] | None:
    """Upload the pending files of a stopped batch that are not in the library yet.

    Returns (files to upload, note about the skipped ones), or None if another process changed the batch.
    """
    _invalidate_cache()
    skipped = _skip_already_in_library(state)

    # Another process may have changed the batch while the library was being fetched
    current = _load_state()
    if _active_message(current) or current.get("run_id") != state.get("run_id"):
        return None

    count = len(state["pending"])
    _start_worker(state)  # with nothing left, it just marks the batch as done
    return count, f" Skipped {skipped} already in the library." if skipped else ""


@mcp.tool(annotations=WRITE)
def resume_upload() -> str:
    """Continue the pending files of a directory upload that was cancelled, or interrupted (e.g. by a server restart).

    The file being sent when the upload stopped may have been uploaded already. Pending files whose name
    matches a title in the library are skipped, as in add_directory. If the library shows that file under
    a different title, it is uploaded again.

    Files that failed are not tried again: use retry_failed for them.
    """
    with _upload_start_lock:
        state = _load_settled_state()
        active = _active_message(state)
        if active:
            return active
        if _batch_status(state) not in ("interrupted", "cancelled"):
            note = "" if state else _corrupt_note()
            return f"Nothing to resume: there are no pending files. {note}".strip()

        restarted = _restart_batch(state)
        if restarted is None:
            return BATCH_CHANGED

    count, note = restarted
    if not count:
        return f"Nothing left to upload.{note}"
    return f"Resumed uploading {count} files.{note} Use upload_status to check progress."


@mcp.tool(annotations=WRITE)
def retry_failed() -> str:
    """Upload again the files that failed in the last directory upload, without repeating the ones that worked.

    If that upload was interrupted or cancelled with files still pending, those are uploaded too. Files whose
    name matches a title in the library are skipped, as in resume_upload. Refuses while an upload is running.
    """
    with _upload_start_lock:
        state = _load_settled_state()
        active = _active_message(state)
        if active:
            return active

        failed = state.get("failed", [])
        retry = [f["path"] for f in failed if f.get("path")]
        without_path = [f for f in failed if not f.get("path")]
        left = len(state.get("pending", []))

        report = ""
        if without_path:
            names = ", ".join(f.get("file") or "unknown" for f in without_path[:10])
            more = f" and {len(without_path) - 10} more" if len(without_path) > 10 else ""
            report = (
                f" {len(without_path)} failed files stay in the failed list, because an older version did not save "
                f"where they are: {names}{more}. Use add_directory or add_document for them."
            )
        if not retry:
            if left:
                report += f" There are {left} pending files: use resume_upload to continue them."
            if not state:
                report = f" {_corrupt_note()}"
            return f"Nothing to retry.{report}".strip()

        state["pending"] = state.get("pending", []) + retry
        state["failed"] = without_path
        restarted = _restart_batch(state)
        if restarted is None:
            return BATCH_CHANGED

    count, note = restarted
    included = f" and {left} files that were still pending" if left else ""
    started = f"Uploading {count} files. Use upload_status to check progress." if count else "Nothing left to upload."
    return f"Queued {len(retry)} failed files{included}.{note} {started}{report}"


@mcp.tool(annotations=WRITE)
def cancel_upload() -> str:
    """Stop the current directory upload, even if another session started it, or give up on an interrupted one.

    The file being sent at that moment may still finish uploading. The files not sent yet are kept as pending:
    resume_upload continues them, and a new add_directory drops them. Nothing is deleted from the library.
    """
    with _upload_start_lock:
        old_run = None
        for attempt in range(3):
            with _state_lock:
                state = _load_state()
                if attempt and state.get("run_id") != old_run:
                    break  # the cancellation is still there
                status = _batch_status(state)
                if status == "cancelled":
                    return "Nothing to cancel: the last upload is already cancelled."
                if status not in ("running", "interrupted"):
                    return "Nothing to cancel: no upload is running or interrupted."
                if not state.get("pending"):
                    return "Nothing to cancel: every file of this upload has already been sent."

                count = len(state["pending"])
                old_run = state.get("run_id")
                state["status"] = "cancelled"
                state["run_id"] = uuid.uuid4().hex  # the worker stops when it finds another run in the file
                state.pop("error", None)
                if status == "running":
                    state["stopping"] = old_run  # until the worker confirms, or the heartbeat goes stale
                    state["heartbeat"] = time.time()
                _save_state(state)
            if status != "running" or _worker_alive():
                break
            # The lock does not cover a worker in another process: it may have been saving at the same time,
            # so look again after a moment
            time.sleep(0.3)

    sending = " The file being sent may still finish uploading." if status == "running" else ""
    return f"Upload cancelled with {count} files pending.{sending} Use resume_upload to continue it."


@mcp.tool(annotations=READ_ONLY)
def upload_status() -> dict:
    """Check the status of a background directory upload.

    "interrupted" means it stopped by itself with files still pending, "cancelled" that cancel_upload stopped it.
    """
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
    elif status == "cancelled":
        result["hint"] = "The upload was cancelled. Use resume_upload to continue with the pending files."
    return result


@mcp.tool(annotations=WRITE)
def add_url(url: str) -> dict:
    """Add a URL to the library for text-to-speech reading."""
    with _priority_upload():
        with _client() as c:
            r = c.post("/v1/reader/reads/add/v2", data={"from_url": url})
            _check(r)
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
                _check(r)
                _invalidate_cache()
                return r.json()
