import os
import threading
import time
from pathlib import Path

import httpx
import pytest
from conftest import join_worker
from respx.models import AllMockedAssertionError

from mcp_elevenreader import server


def names(entries):
    return [e["file"] for e in entries]


def run_in_thread(target, *args):
    thread = threading.Thread(target=target, args=args, daemon=True)
    thread.start()
    return thread


# --- Safety of the test setup ---

def test_unmocked_requests_fail():
    with pytest.raises(AllMockedAssertionError):
        httpx.get("https://api.elevenlabs.io/v1/not-mocked")


# --- Worker ---

def test_three_429s_put_the_file_in_failed_and_the_next_one_uploads(api, books, write_state, read_state):
    first, second = books("a.epub", "b.epub")
    write_state([first, second])
    api.upload.side_effect = [httpx.Response(429)] * 3 + [httpx.Response(200, json={"read_id": "r-b"})]

    server._upload_worker()

    state = read_state()
    assert names(state["failed"]) == ["a.epub"]
    assert "429" in state["failed"][0]["error"]
    assert state["pending"] == []
    assert [(u["file"], u["read_id"]) for u in state["uploaded"]] == [("b.epub", "r-b")]
    assert state["status"] == "done"
    assert state["progress"] == "2/2"
    assert api.sent_files() == ["a.epub"] * 3 + ["b.epub"]


@pytest.mark.parametrize("responses", [
    [httpx.Response(429), httpx.Response(429), httpx.Response(200, json={"read_id": "r"})],
    [httpx.ConnectError("down"), httpx.Response(500), httpx.Response(200, json={"read_id": "r"})],
])
def test_upload_recovers_on_the_last_attempt(api, books, write_state, read_state, responses):
    write_state(books("a.epub"))
    api.upload.side_effect = responses

    server._upload_worker()

    assert names(read_state()["uploaded"]) == ["a.epub"]
    assert read_state()["failed"] == []


@pytest.mark.parametrize("responses, error", [
    ([httpx.Response(500)] * 3, "500"),
    ([httpx.ConnectError("down")] * 3, "down"),
    ([httpx.ConnectError("down"), httpx.ConnectError("down"), httpx.Response(429)], "429"),
    ([httpx.Response(429), httpx.Response(429), httpx.ConnectError("down")], "down"),
])
def test_exhausted_retries_record_the_last_error(api, books, write_state, read_state, responses, error):
    write_state(books("a.epub"))
    api.upload.side_effect = responses

    server._upload_worker()

    state = read_state()
    assert names(state["failed"]) == ["a.epub"]
    assert error in state["failed"][0]["error"]
    assert (state["uploaded"], state["pending"]) == ([], [])
    assert api.upload.call_count == 3


class BrokenBody(httpx.SyncByteStream):
    def __iter__(self):
        raise httpx.ReadError("connection lost")


@pytest.mark.parametrize("response", [
    httpx.Response(200, text="not json"),
    httpx.Response(200, json={"unexpected": 1}),
    httpx.Response(200, stream=BrokenBody()),
])
def test_bad_response_after_a_successful_post_is_not_uploaded_again(api, books, write_state, read_state, response):
    write_state(books("a.epub"))
    api.upload.side_effect = [response]

    server._upload_worker()

    state = read_state()
    assert api.upload.call_count == 1
    assert names(state["uploaded"]) == ["a.epub"]
    assert state["uploaded"][0]["read_id"] is None
    assert "could not be read" in state["uploaded"][0]["note"]
    assert (state["failed"], state["pending"]) == ([], [])


def test_worker_that_dies_leaves_an_interrupted_batch_that_resumes(api, books, write_state, read_state, monkeypatch):
    write_state(books("a.epub", "b.epub"))

    def explode(*args):
        raise RuntimeError("boom")

    with monkeypatch.context() as m:
        m.setattr(server, "_upload_file", explode)
        server._upload_worker()

    status = server.upload_status()
    assert read_state()["status"] == status["status"] == "interrupted"
    assert "boom" in status["error"]
    assert status["pending"] == 2

    assert "Resumed uploading 2 files" in server.resume_upload()
    join_worker()
    assert names(read_state()["uploaded"]) == ["a.epub", "b.epub"]
    assert "error" not in server.upload_status()


def test_worker_stops_if_the_state_cannot_be_saved(api, books, write_state, read_state, monkeypatch):
    write_state(books("a.epub", "b.epub"))

    def disk_full(*args):
        raise OSError("disk full")

    with monkeypatch.context() as m:
        m.setattr(server.os, "replace", disk_full)
        server._upload_worker()

    assert api.upload.call_count == 0
    assert len(read_state()["pending"]) == 2
    assert server.upload_status()["status"] == "interrupted"  # no heartbeat was ever saved


def test_worker_invalidates_the_reads_cache_after_each_upload(api, books, write_state):
    cached = [{"read_id": "old", "title": "old"}]
    seen = []

    def accept(request):
        seen.append(server._reads_cache["data"])
        server._reads_cache.update(data=cached, expires_at=time.time() + 60)
        return httpx.Response(200, json={"read_id": "r"})

    api.upload.side_effect = accept
    write_state(books("a.epub", "b.epub"))

    server._upload_worker()

    assert seen == [None, None]
    assert server._reads_cache["data"] is None


# --- Heartbeat and ownership ---

def test_heartbeat_is_saved_before_each_attempt(api, books, write_state, read_state, monkeypatch):
    now = [1000.0]
    beats = []
    monkeypatch.setattr(server.time, "time", lambda: now[0])

    def reject(request):
        beats.append(read_state()["heartbeat"])
        now[0] += 50
        return httpx.Response(429)

    api.upload.side_effect = reject
    write_state(books("a.epub"))

    server._upload_worker()

    assert beats == [1000, 1050, 1100]
    assert read_state()["heartbeat"] == 1150


def test_heartbeat_is_saved_while_a_file_is_being_sent(books, write_state, read_state, monkeypatch):
    [path] = books("a.epub")
    state = write_state([path])
    monkeypatch.setattr(server, "HEARTBEAT_INTERVAL", 0)

    with server._HeartbeatFile(path, state) as f:
        assert "heartbeat" not in read_state()
        f.read(1)

    assert read_state()["heartbeat"] == pytest.approx(time.time(), abs=5)


def test_worker_sends_files_through_the_heartbeat_reader(api, books, write_state, monkeypatch):
    write_state(books("a.epub"))
    reads = []
    real_read = server._HeartbeatFile.read

    def spy(self, size=-1):
        reads.append(size)
        return real_read(self, size)

    monkeypatch.setattr(server._HeartbeatFile, "read", spy)
    server._upload_worker()

    assert reads
    assert b"book a.epub" in api.upload.calls[0].request.content


def test_heartbeat_is_saved_while_the_queue_is_paused(api, books, write_state, read_state, monkeypatch):
    monkeypatch.setattr(server, "HEARTBEAT_INTERVAL", 0.001)
    write_state(books("a.epub"))
    server._upload_pause.clear()
    beat = threading.Event()
    save = server._save_progress

    def spy(state):
        save(state)
        beat.set()

    monkeypatch.setattr(server, "_save_progress", spy)
    worker = run_in_thread(server._upload_worker)

    assert beat.wait(5)
    assert api.upload.call_count == 0
    server._upload_pause.set()
    worker.join(5)
    assert names(read_state()["uploaded"]) == ["a.epub"]


def test_worker_stops_when_another_run_owns_the_state(api, books, write_state, read_state):
    paths = books("a.epub", "b.epub")
    write_state(paths, run_id="mine")

    def taken_over(request):
        write_state(paths, run_id="other", heartbeat=time.time())
        return httpx.Response(200, json={"read_id": "r"})

    api.upload.side_effect = taken_over

    server._upload_worker("mine")

    assert api.upload.call_count == 1
    assert read_state()["run_id"] == "other"
    assert read_state()["pending"] == paths


def test_worker_does_not_adopt_the_batch_of_another_run(api, books, write_state):
    write_state(books("a.epub"), run_id="other")
    server._upload_worker("mine")
    assert api.upload.call_count == 0


# --- State file ---

def test_state_file_location(monkeypatch, tmp_path):
    for var in ("ELEVENREADER_STATE_DIR", "XDG_STATE_HOME"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    assert server._default_state_file() == tmp_path / ".local/state/mcp-elevenreader/upload_state.json"

    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "xdg"))
    assert server._default_state_file() == tmp_path / "xdg/mcp-elevenreader/upload_state.json"

    monkeypatch.setenv("ELEVENREADER_STATE_DIR", str(tmp_path / "own"))
    assert server._default_state_file() == tmp_path / "own/upload_state.json"


def test_save_creates_the_directory(monkeypatch, tmp_path):
    monkeypatch.setattr(server, "STATE_FILE", tmp_path / "x" / "y" / "upload_state.json")
    server._save_state({"status": "done", "dir": "Книги"})
    assert server._load_state() == {"status": "done", "dir": "Книги"}


def test_failed_save_keeps_the_previous_state(monkeypatch):
    server._save_state({"status": "done"})

    def fail(src, dst):
        assert Path(src).parent == Path(dst).parent
        raise OSError("no")

    with monkeypatch.context() as m:
        m.setattr(server.os, "replace", fail)
        with pytest.raises(OSError):
            server._save_state({"status": "running"})

    assert server._load_state() == {"status": "done"}
    assert os.listdir(server.STATE_FILE.parent) == ["upload_state.json"]


def test_save_retries_while_another_process_reads_the_file(monkeypatch):
    real_replace = os.replace
    failures = [PermissionError("in use"), PermissionError("in use")]

    def replace(src, dst):
        if failures:
            raise failures.pop()
        real_replace(src, dst)

    with monkeypatch.context() as m:
        m.setattr(server.os, "replace", replace)
        server._save_state({"status": "done"})

    assert server._load_state() == {"status": "done"}


@pytest.mark.parametrize("content", [b'{"status": "runn', b"", b"\xff\xfe", b"[]"])
def test_corrupt_state_is_set_aside(content, books):
    server.STATE_FILE.write_bytes(content)

    status = server.upload_status()

    [backup] = server.STATE_FILE.parent.glob("*.corrupt-*")
    assert backup.read_bytes() == content
    assert status["status"] == "no upload in progress"
    assert str(backup) in status["note"]
    assert str(backup) in server.resume_upload()

    books("a.epub")
    assert server.add_directory(str(books.root)).startswith("Started uploading 1 files")
    join_worker()
    assert backup.read_bytes() == content


# --- Interrupted uploads ---

@pytest.mark.parametrize("age, expected", [
    (None, "interrupted"),
    (185, "interrupted"),
    (-240, "interrupted"),  # the clock was set back
    (120, "running"),
])
def test_status_depends_on_the_heartbeat(write_state, age, expected):
    write_state(["/a.epub"], **({} if age is None else {"heartbeat": time.time() - age}))
    status = server.upload_status()
    assert status["status"] == expected
    assert ("resume_upload" in status.get("hint", "")) == (expected == "interrupted")


def test_server_start_does_not_resume_by_itself(api, books, write_state, read_state, monkeypatch):
    before = write_state(books("a.epub"))
    monkeypatch.setattr(server.mcp, "run", lambda **kwargs: None)
    server.main()
    assert server._upload_thread is None
    assert api.upload.call_count == 0
    assert read_state() == before


def test_live_worker_is_running_even_with_a_stale_heartbeat(books, write_state, monkeypatch):
    books("new.epub")
    write_state(["/a.epub"], heartbeat=0)
    release = threading.Event()
    monkeypatch.setattr(server, "_upload_thread", run_in_thread(release.wait, 5))
    assert server.upload_status()["status"] == "running"
    assert "already in progress" in server.resume_upload()
    assert "already in progress" in server.add_directory(str(books.root), discard_pending=True)
    release.set()


def test_batch_stopped_after_its_last_file_is_done(write_state):
    write_state([], heartbeat=0)
    assert server.upload_status()["status"] == "done"
    assert "Nothing to resume" in server.resume_upload()


def test_resume_continues_the_pending_files(api, books, write_state, read_state, tmp_path):
    [pending] = books("b.epub")
    write_state([str(tmp_path / "gone.epub"), pending], total=3, uploaded=[{"file": "a.epub", "read_id": "r-a"}])

    assert "Resumed uploading 2 files" in server.resume_upload()
    join_worker()

    state = read_state()
    assert state["status"] == "done"
    assert names(state["uploaded"]) == ["a.epub", "b.epub"]
    assert names(state["failed"]) == ["gone.epub"]
    assert "not found" in state["failed"][0]["error"]
    assert state["pending"] == []
    assert state["progress"] == "3/3"
    assert api.sent_files() == ["b.epub"]


@pytest.mark.parametrize("title", ["a", "a.epub"])
def test_resume_skips_files_already_in_the_library(api, books, write_state, read_state, title):
    write_state(books("a.epub", "b.epub"))
    api.titles = [title]

    assert "Skipped 1 already in the library" in server.resume_upload()
    join_worker()

    state = read_state()
    assert names(state["uploaded"]) == ["a.epub", "b.epub"]
    assert state["uploaded"][0]["read_id"] == f"lib-{title}"
    assert api.sent_files() == ["b.epub"]


def test_resume_with_everything_in_the_library_finishes_the_batch(api, books, write_state):
    write_state(books("a.epub"))
    api.titles = ["a"]
    assert "Nothing left to upload" in server.resume_upload()
    join_worker()
    assert server.upload_status()["status"] == "done"
    assert api.upload.call_count == 0


def test_resume_does_not_confuse_files_with_the_same_name(api, books, write_state, read_state):
    _, second = books("x/part1.epub", "y/part1.epub")
    write_state([second], total=2, uploaded=[{"file": "part1.epub", "read_id": "lib-part1"}])
    api.titles = ["part1"]

    server.resume_upload()
    join_worker()

    assert api.upload.call_count == 1
    assert len(read_state()["uploaded"]) == 2


def test_resume_refuses_while_another_process_is_uploading(api, books, write_state, read_state):
    before = write_state(books("a.epub"), heartbeat=time.time())
    assert "already in progress" in server.resume_upload()
    assert read_state() == before
    assert server._upload_thread is None


def test_resume_backs_off_if_another_process_resumes_first(api, books, write_state, read_state):
    paths = books("a.epub")
    write_state(paths, run_id="old")

    def other_process_resumes(request):
        write_state(paths, run_id="other", heartbeat=time.time())
        return httpx.Response(200, json={"items": []})

    api.books.side_effect = other_process_resumes

    assert "Another process" in server.resume_upload()
    assert read_state()["run_id"] == "other"
    assert server._upload_thread is None


def test_resume_with_a_failing_library_request_keeps_the_batch(api, books, write_state, read_state):
    before = write_state(books("a.epub"))
    api.books.side_effect = [httpx.Response(500)]
    with pytest.raises(httpx.HTTPStatusError):
        server.resume_upload()
    assert read_state() == before


@pytest.mark.parametrize("state", [None, "done"])
def test_resume_with_nothing_pending(api, write_state, state):
    if state:
        write_state([], status=state)
    assert "Nothing to resume" in server.resume_upload()
    assert api.upload.call_count == 0


# --- add_directory ---

def test_add_directory_uploads_everything(api, books, read_state):
    books("b.epub", "sub/a.PDF", "notes.txt", ".hidden.epub")
    api.titles = ["b"]
    books("c.epub")

    assert server.add_directory(str(books.root)).startswith("Started uploading 2 files")
    join_worker()

    assert read_state()["status"] == "done"
    assert api.sent_files() == ["c.epub", "a.PDF"]


@pytest.mark.parametrize("discard_pending", [False, True])
def test_add_directory_refuses_while_another_process_is_uploading(
    api, books, write_state, read_state, discard_pending
):
    books("new.epub")
    before = write_state(["/a.epub"], heartbeat=time.time())
    assert "already in progress" in server.add_directory(str(books.root), discard_pending=discard_pending)
    assert read_state() == before
    assert server._upload_thread is None


def test_add_directory_keeps_interrupted_pending_files_unless_discarded(api, books, write_state, read_state):
    books("new.epub")
    before = write_state(["/a.epub", "/b.epub"])

    message = server.add_directory(str(books.root))
    assert "2 pending files" in message and "resume_upload" in message and "discard_pending" in message
    assert read_state() == before

    assert server.add_directory(str(books.root), discard_pending=True).startswith("Started uploading 1 files")
    join_worker()
    assert names(read_state()["uploaded"]) == ["new.epub"]
    assert api.sent_files() == ["new.epub"]


def test_discard_pending_drops_nothing_if_there_is_nothing_to_upload(api, books, write_state, read_state):
    before = write_state(["/a.epub"])
    assert "No matching files" in server.add_directory(str(books.root), discard_pending=True)
    assert read_state() == before


def test_add_directory_stores_absolute_paths(api, books, read_state, monkeypatch, tmp_path):
    [path] = books("a.epub")
    monkeypatch.chdir(tmp_path)
    queued = []
    monkeypatch.setattr(server, "_start_worker", lambda state: queued.extend(state["pending"]))
    server.add_directory("books")
    assert [os.path.realpath(q) for q in queued] == [os.path.realpath(path)]
    assert os.path.isabs(queued[0])


def test_add_directory_explains_why_there_is_nothing_to_do(api, books):
    [path] = books("a.epub")
    api.titles = ["a"]
    assert "directory not found" in server.add_directory(str(books.root / "missing"))
    assert "not a directory" in server.add_directory(path)
    assert "No matching files found" in server.add_directory(str(books.root), ".pdf")
    assert "No matching files found" in server.add_directory(str(books.root), "")
    assert server.add_directory(str(books.root)) == "All files already uploaded."
    assert not server.STATE_FILE.exists()


@pytest.mark.parametrize("extensions", ["epub,pdf", ".EPUB, PDF", " Epub , .pdf,"])
def test_add_directory_accepts_any_spelling_of_extensions(api, books, extensions):
    books("a.epub", "b.Pdf", "c.txt")
    assert server.add_directory(str(books.root), extensions).startswith("Started uploading 2 files")
    join_worker()


# --- Priority uploads ---

def test_queue_stays_paused_until_the_last_priority_upload_ends(api, books):
    [path] = books("a.epub")
    started = threading.Event()
    release = threading.Event()

    def respond(request):
        if b"from_url" in request.content:
            started.set()
            assert release.wait(5)
        return httpx.Response(200, json={"read_id": "r"})

    api.upload.side_effect = respond
    slow = run_in_thread(server.add_url, "https://example.com")
    assert started.wait(5)

    server.add_document(path)
    assert not server._upload_pause.is_set()

    release.set()
    slow.join(5)
    assert server._upload_pause.is_set()


def test_failed_priority_upload_releases_the_queue(api):
    api.upload.side_effect = [httpx.Response(500)]
    with pytest.raises(httpx.HTTPStatusError):
        server.add_url("https://example.com")
    assert server._upload_pause.is_set()
