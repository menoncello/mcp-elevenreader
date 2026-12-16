import os
import threading
import time
from pathlib import Path

import httpx
import pytest
from conftest import join_worker
from respx.models import AllMockedAssertionError

from mcp_elevenreader import client, library, server, uploads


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

    uploads._upload_worker()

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

    uploads._upload_worker()

    assert names(read_state()["uploaded"]) == ["a.epub"]
    assert read_state()["failed"] == []


@pytest.mark.parametrize("responses, error", [
    ([httpx.Response(500)] * 3, "500"),
    ([httpx.ConnectError("down")] * 3, "down"),
    ([httpx.ConnectError("down"), httpx.ConnectError("down"), httpx.Response(429)], "429"),
    ([httpx.Response(429), httpx.Response(429), httpx.ConnectError("down")], "down"),
    ([httpx.Response(500), httpx.Response(500), httpx.Response(401)], "401"),  # only one: not a credentials problem yet
])
def test_exhausted_retries_record_the_last_error(api, books, write_state, read_state, responses, error):
    write_state(books("a.epub"))
    api.upload.side_effect = responses

    uploads._upload_worker()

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

    uploads._upload_worker()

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
        m.setattr(uploads, "_upload_file", explode)
        uploads._upload_worker()

    status = uploads.upload_status()
    assert read_state()["status"] == status["status"] == "interrupted"
    assert "boom" in status["error"]
    assert status["pending"] == 2

    assert "Resumed uploading 2 files" in uploads.resume_upload()
    join_worker()
    assert names(read_state()["uploaded"]) == ["a.epub", "b.epub"]
    assert "error" not in uploads.upload_status()


def test_worker_stops_if_the_state_cannot_be_saved(api, books, write_state, read_state, monkeypatch):
    write_state(books("a.epub", "b.epub"))

    def disk_full(*args):
        raise OSError("disk full")

    with monkeypatch.context() as m:
        m.setattr(os, "replace", disk_full)
        uploads._upload_worker()

    assert api.upload.call_count == 0
    assert len(read_state()["pending"]) == 2
    assert uploads.upload_status()["status"] == "interrupted"  # no heartbeat was ever saved


def test_worker_invalidates_the_reads_cache_after_each_upload(api, books, write_state):
    cached = [{"read_id": "old", "title": "old"}]
    seen = []

    def accept(request):
        seen.append(library._reads_cache["data"])
        library._reads_cache.update(data=cached, expires_at=time.time() + 60)
        return httpx.Response(200, json={"read_id": "r"})

    api.upload.side_effect = accept
    write_state(books("a.epub", "b.epub"))

    uploads._upload_worker()

    assert seen == [None, None]
    assert library._reads_cache["data"] is None


# --- Heartbeat and ownership ---

def test_heartbeat_is_saved_before_each_attempt(api, books, write_state, read_state, monkeypatch):
    now = [1000.0]
    beats = []
    monkeypatch.setattr(time, "time", lambda: now[0])

    def reject(request):
        beats.append(read_state()["heartbeat"])
        now[0] += 50
        return httpx.Response(429)

    api.upload.side_effect = reject
    write_state(books("a.epub"))

    uploads._upload_worker()

    assert beats == [1000, 1050, 1100]
    assert read_state()["heartbeat"] == 1150


def test_heartbeat_is_saved_while_a_file_is_being_sent(books, write_state, read_state, monkeypatch):
    [path] = books("a.epub")
    state = write_state([path])
    monkeypatch.setattr(uploads, "HEARTBEAT_INTERVAL", 0)

    with uploads._HeartbeatFile(path, state) as f:
        assert "heartbeat" not in read_state()
        f.read(1)

    assert read_state()["heartbeat"] == pytest.approx(time.time(), abs=5)


def test_worker_sends_files_through_the_heartbeat_reader(api, books, write_state, monkeypatch):
    write_state(books("a.epub"))
    reads = []
    real_read = uploads._HeartbeatFile.read

    def spy(self, size=-1):
        reads.append(size)
        return real_read(self, size)

    monkeypatch.setattr(uploads._HeartbeatFile, "read", spy)
    uploads._upload_worker()

    assert reads
    assert b"book a.epub" in api.upload.calls[0].request.content


def test_heartbeat_is_saved_while_the_queue_is_paused(api, books, write_state, read_state, monkeypatch):
    monkeypatch.setattr(uploads, "HEARTBEAT_INTERVAL", 0.001)
    write_state(books("a.epub"))
    uploads._upload_pause.clear()
    beat = threading.Event()
    save = uploads._save_progress

    def spy(state):
        save(state)
        beat.set()

    monkeypatch.setattr(uploads, "_save_progress", spy)
    worker = run_in_thread(uploads._upload_worker)

    assert beat.wait(5)
    assert api.upload.call_count == 0
    uploads._upload_pause.set()
    worker.join(5)
    assert names(read_state()["uploaded"]) == ["a.epub"]


def test_worker_stops_when_another_run_owns_the_state(api, books, write_state, read_state):
    paths = books("a.epub", "b.epub")
    write_state(paths, run_id="mine")

    def taken_over(request):
        write_state(paths, run_id="other", heartbeat=time.time())
        return httpx.Response(200, json={"read_id": "r"})

    api.upload.side_effect = taken_over

    uploads._upload_worker("mine")

    assert api.upload.call_count == 1
    assert read_state()["run_id"] == "other"
    assert read_state()["pending"] == paths


def test_worker_does_not_adopt_the_batch_of_another_run(api, books, write_state):
    write_state(books("a.epub"), run_id="other")
    uploads._upload_worker("mine")
    assert api.upload.call_count == 0


# --- State file ---

def test_state_file_location(monkeypatch, tmp_path):
    for var in ("ELEVENREADER_STATE_DIR", "XDG_STATE_HOME"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    assert uploads._default_state_file() == tmp_path / ".local/state/mcp-elevenreader/upload_state.json"

    monkeypatch.setenv("XDG_STATE_HOME", str(tmp_path / "xdg"))
    assert uploads._default_state_file() == tmp_path / "xdg/mcp-elevenreader/upload_state.json"

    monkeypatch.setenv("ELEVENREADER_STATE_DIR", str(tmp_path / "own"))
    assert uploads._default_state_file() == tmp_path / "own/upload_state.json"


def test_save_creates_the_directory(monkeypatch, tmp_path):
    monkeypatch.setattr(uploads, "STATE_FILE", tmp_path / "x" / "y" / "upload_state.json")
    uploads._save_state({"status": "done", "dir": "Книги"})
    assert uploads._load_state() == {"status": "done", "dir": "Книги"}


def test_failed_save_keeps_the_previous_state(monkeypatch):
    uploads._save_state({"status": "done"})

    def fail(src, dst):
        assert Path(src).parent == Path(dst).parent
        raise OSError("no")

    with monkeypatch.context() as m:
        m.setattr(os, "replace", fail)
        with pytest.raises(OSError):
            uploads._save_state({"status": "running"})

    assert uploads._load_state() == {"status": "done"}
    assert os.listdir(uploads.STATE_FILE.parent) == ["upload_state.json"]


def test_save_retries_while_another_process_reads_the_file(monkeypatch):
    real_replace = os.replace
    failures = [PermissionError("in use"), PermissionError("in use")]

    def replace(src, dst):
        if failures:
            raise failures.pop()
        real_replace(src, dst)

    with monkeypatch.context() as m:
        m.setattr(os, "replace", replace)
        uploads._save_state({"status": "done"})

    assert uploads._load_state() == {"status": "done"}


@pytest.mark.parametrize("content", [b'{"status": "runn', b"", b"\xff\xfe", b"[]"])
def test_corrupt_state_is_set_aside(content, books):
    uploads.STATE_FILE.write_bytes(content)

    status = uploads.upload_status()

    [backup] = uploads.STATE_FILE.parent.glob("*.corrupt-*")
    assert backup.read_bytes() == content
    assert status["status"] == "no upload in progress"
    assert str(backup) in status["note"]
    assert str(backup) in uploads.resume_upload()

    books("a.epub")
    assert uploads.add_directory(str(books.root)).startswith("Started uploading 1 files")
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
    status = uploads.upload_status()
    assert status["status"] == expected
    assert ("resume_upload" in status.get("hint", "")) == (expected == "interrupted")


def test_server_start_does_not_resume_by_itself(api, books, write_state, read_state, monkeypatch):
    before = write_state(books("a.epub"))
    monkeypatch.setattr(server.mcp, "run", lambda **kwargs: None)
    server.main()
    assert uploads._upload_thread is None
    assert api.upload.call_count == 0
    assert read_state() == before


def test_live_worker_is_running_even_with_a_stale_heartbeat(books, write_state, monkeypatch):
    books("new.epub")
    write_state(["/a.epub"], heartbeat=0)
    release = threading.Event()
    monkeypatch.setattr(uploads, "_upload_thread", run_in_thread(release.wait, 5))
    assert uploads.upload_status()["status"] == "running"
    assert "already in progress" in uploads.resume_upload()
    assert "already in progress" in uploads.add_directory(str(books.root), discard_pending=True)
    release.set()


def test_batch_stopped_after_its_last_file_is_done(write_state):
    write_state([], heartbeat=0)
    assert uploads.upload_status()["status"] == "done"
    assert "Nothing to resume" in uploads.resume_upload()


def test_resume_continues_the_pending_files(api, books, write_state, read_state, tmp_path):
    [pending] = books("b.epub")
    write_state([str(tmp_path / "gone.epub"), pending], total=3, uploaded=[{"file": "a.epub", "read_id": "r-a"}])

    assert "Resumed uploading 2 files" in uploads.resume_upload()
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

    assert "Skipped 1 already in the library" in uploads.resume_upload()
    join_worker()

    state = read_state()
    assert names(state["uploaded"]) == ["a.epub", "b.epub"]
    assert state["uploaded"][0]["read_id"] == f"lib-{title}"
    assert api.sent_files() == ["b.epub"]


def test_resume_with_everything_in_the_library_finishes_the_batch(api, books, write_state):
    write_state(books("a.epub"))
    api.titles = ["a"]
    assert "Nothing left to upload" in uploads.resume_upload()
    join_worker()
    assert uploads.upload_status()["status"] == "done"
    assert api.upload.call_count == 0


def test_resume_does_not_confuse_files_with_the_same_name(api, books, write_state, read_state):
    _, second = books("x/part1.epub", "y/part1.epub")
    write_state([second], total=2, uploaded=[{"file": "part1.epub", "read_id": "lib-part1"}])
    api.titles = ["part1"]

    uploads.resume_upload()
    join_worker()

    assert api.upload.call_count == 1
    assert len(read_state()["uploaded"]) == 2


def test_resume_refuses_while_another_process_is_uploading(api, books, write_state, read_state):
    before = write_state(books("a.epub"), heartbeat=time.time())
    assert "already in progress" in uploads.resume_upload()
    assert read_state() == before
    assert uploads._upload_thread is None


def test_resume_backs_off_if_another_process_resumes_first(api, books, write_state, read_state):
    paths = books("a.epub")
    write_state(paths, run_id="old")

    def other_process_resumes(request):
        write_state(paths, run_id="other", heartbeat=time.time())
        return httpx.Response(200, json={"items": []})

    api.books.side_effect = other_process_resumes

    assert "Another process" in uploads.resume_upload()
    assert read_state()["run_id"] == "other"
    assert uploads._upload_thread is None


def test_resume_with_a_failing_library_request_keeps_the_batch(api, books, write_state, read_state):
    before = write_state(books("a.epub"))
    api.books.side_effect = [httpx.Response(500)]
    with pytest.raises(client.ApiError, match="500"):
        uploads.resume_upload()
    assert read_state() == before


@pytest.mark.parametrize("state", [None, "done"])
def test_resume_with_nothing_pending(api, write_state, state):
    if state:
        write_state([], status=state)
    assert "Nothing to resume" in uploads.resume_upload()
    assert api.upload.call_count == 0


# --- Invalid credentials during an upload ---

TOKEN_REJECTED = httpx.Response(400, json={"error": {"code": 400, "message": "TOKEN_EXPIRED"}})


def test_refresh_token_rejected_mid_batch_keeps_the_files_pending(api, books, write_state, read_state):
    first, second, third = books("a.epub", "b.epub", "c.epub")
    write_state([first, second, third])
    token = api.token.return_value

    def accept_and_expire(request):
        client._token_cache["expires_at"] = 0
        api.token.return_value = TOKEN_REJECTED
        return httpx.Response(200, json={"read_id": "r"})

    api.upload.side_effect = accept_and_expire
    uploads._upload_worker()

    state = read_state()
    assert (state["status"], state["pending"], state["failed"]) == ("interrupted", [second, third], [])
    assert names(state["uploaded"]) == ["a.epub"]
    status = uploads.upload_status()
    assert "ELEVEN_REFRESH_TOKEN is no longer valid" in status["error"]
    assert "Get refresh token" in status["error"]
    assert "unexpectedly" not in status["error"]

    # Still the bad token: nothing changes
    with pytest.raises(client.AuthError, match="TOKEN_EXPIRED"):
        uploads.resume_upload()
    assert read_state() == state

    # The token was replaced
    api.token.return_value = token
    api.upload.side_effect = api._accept
    assert "Resumed uploading 2 files" in uploads.resume_upload()
    join_worker()

    state = read_state()
    assert (state["status"], state["pending"], state["failed"]) == ("done", [], [])
    assert state["progress"] == "3/3"
    assert "error" not in state
    assert api.sent_files() == ["a.epub", "b.epub", "c.epub"]


def test_missing_token_stops_the_batch(api, books, write_state, read_state, monkeypatch):
    paths = books("a.epub", "b.epub")
    write_state(paths)
    monkeypatch.delenv("ELEVEN_REFRESH_TOKEN")

    uploads._upload_worker()

    state = read_state()
    assert (state["status"], state["pending"], state["failed"]) == ("interrupted", paths, [])
    assert "ELEVEN_REFRESH_TOKEN env var is not set" in state["error"]


@pytest.mark.parametrize("responses", [
    [httpx.Response(401)] * 2,
    [httpx.Response(401), httpx.Response(500), httpx.Response(401)],
])
def test_repeated_401s_stop_the_batch(api, books, write_state, read_state, responses):
    paths = books("a.epub", "b.epub")
    write_state(paths)
    api.upload.side_effect = responses

    uploads._upload_worker()

    state = read_state()
    assert (state["status"], state["pending"], state["failed"]) == ("interrupted", paths, [])
    assert "a new one did not work either" in state["error"] and "Get refresh token" in state["error"]
    assert "next call" not in state["error"]
    assert "HTTP 401, POST /v1/reader/reads/add/v2" in state["error"]
    assert api.upload.call_count == len(responses)


def test_a_single_401_is_retried_with_a_new_token(api, books, write_state, read_state):
    write_state(books("a.epub"))
    api.upload.side_effect = [httpx.Response(401), httpx.Response(200, json={"read_id": "r"})]
    uploads._upload_worker()
    assert read_state()["status"] == "done"
    assert names(read_state()["uploaded"]) == ["a.epub"]
    assert api.token.call_count == 2


@pytest.mark.parametrize("failure", [httpx.ConnectError("down"), httpx.ReadTimeout("slow"), httpx.Response(503)])
def test_temporary_failure_at_the_token_endpoint_is_retried(api, books, write_state, read_state, failure):
    write_state(books("a.epub"))
    api.token.side_effect = [failure, api.token.return_value]
    uploads._upload_worker()
    assert read_state()["status"] == "done"
    assert names(read_state()["uploaded"]) == ["a.epub"]


# --- cancel_upload ---

class SlowUpload:
    """Holds the upload of the first file until the test releases it."""

    def __init__(self, api, response=None):
        self.started = threading.Event()
        self.release = threading.Event()
        self.response = response or httpx.Response(200, json={"read_id": "r-slow"})
        self.api = api
        api.upload.side_effect = self.respond

    def respond(self, request):
        if self.started.is_set():
            return self.api._accept(request)
        self.started.set()
        assert self.release.wait(5)
        return self.response


def test_cancel_during_a_batch(api, books, read_state):
    paths = books("a.epub", "b.epub", "c.epub")
    slow = SlowUpload(api)
    uploads.add_directory(str(books.root))
    assert slow.started.wait(5)

    message = uploads.cancel_upload()
    assert "cancelled with 3 files pending" in message and "may still finish" in message
    assert read_state()["pending"] == paths
    assert uploads.upload_status()["status"] == "cancelled"
    assert "already cancelled" in uploads.cancel_upload()

    slow.release.set()
    join_worker()

    # The file that was being sent did finish, and is not sent again
    state = read_state()
    assert state["status"] == "cancelled"
    assert "stopping" not in state
    assert names(state["uploaded"]) == ["a.epub"]
    assert state["pending"] == paths[1:]
    assert (state["failed"], state["progress"], state["total"]) == ([], "1/3", 3)
    assert api.sent_files() == ["a.epub"]

    assert "Resumed uploading 2 files" in uploads.resume_upload()
    join_worker()
    assert read_state()["status"] == "done"
    assert api.sent_files() == ["a.epub", "b.epub", "c.epub"]


def test_cancel_cannot_be_overwritten_by_a_save_in_progress(books, write_state, read_state, monkeypatch):
    state = write_state(books("a.epub"), run_id="mine", heartbeat=time.time())
    update = uploads._update_progress_text
    cancels = []

    def cancel_between_check_and_write(state):
        if not cancels:
            cancels.append(run_in_thread(uploads.cancel_upload))
            cancels[0].join(0.2)
            assert cancels[0].is_alive()  # waiting for the save to end
        update(state)

    monkeypatch.setattr(uploads, "_update_progress_text", cancel_between_check_and_write)
    uploads._save_progress(state)
    cancels[0].join(5)
    assert read_state()["status"] == "cancelled"


def test_cancel_stops_the_retries_of_the_current_file(api, books, read_state):
    paths = books("a.epub")
    slow = SlowUpload(api, httpx.Response(500))
    uploads.add_directory(str(books.root))
    assert slow.started.wait(5)
    uploads.cancel_upload()
    slow.release.set()
    join_worker()
    assert (read_state()["status"], read_state()["pending"], read_state()["failed"]) == ("cancelled", paths, [])
    assert api.upload.call_count == 1


def test_nothing_starts_while_the_cancelled_worker_is_still_sending(api, books, read_state, monkeypatch):
    monkeypatch.setattr(uploads, "STOP_WAIT", 0.01)
    books("a.epub", "b.epub")
    slow = SlowUpload(api)
    uploads.add_directory(str(books.root))
    assert slow.started.wait(5)
    uploads.cancel_upload()
    cancelled = read_state()

    for refusal in (uploads.resume_upload(), uploads.retry_failed(), uploads.add_directory(str(books.root))):
        assert "told to stop" in refusal
    assert read_state() == cancelled
    slow.release.set()
    join_worker()
    assert api.sent_files() == ["a.epub"]


def test_resume_waits_for_the_cancelled_worker(api, books, read_state):
    books("a.epub", "b.epub")
    slow = SlowUpload(api)
    uploads.add_directory(str(books.root))
    assert slow.started.wait(5)
    uploads.cancel_upload()

    timer = threading.Timer(0.2, slow.release.set)
    timer.start()
    assert "Resumed uploading 1 files" in uploads.resume_upload()
    join_worker()
    assert api.sent_files() == ["a.epub", "b.epub"]
    assert read_state()["progress"] == "2/2"


def test_cancel_the_upload_of_another_process(api, books, write_state, read_state, monkeypatch):
    paths = books("a.epub", "b.epub")
    theirs = write_state(paths, run_id="theirs", heartbeat=time.time())

    assert "cancelled with 2 files pending" in uploads.cancel_upload()
    assert uploads.upload_status()["status"] == "cancelled"

    # The other process may still be sending a.epub
    assert "told to stop" in uploads.resume_upload()
    assert "told to stop" in uploads.add_directory(str(books.root))
    with pytest.raises(uploads._UploadTakenOver):
        uploads._save_progress(theirs)
    assert read_state()["status"] == "cancelled"

    # It finishes the file and confirms
    finished = {"pending": paths[1:], "uploaded": [{"file": "a.epub", "read_id": "r"}]}
    uploads._confirm_stopped("theirs", {**theirs, **finished})
    assert "Resumed uploading 1 files" in uploads.resume_upload()
    join_worker()
    assert api.sent_files() == ["b.epub"]


def test_process_that_never_confirms_does_not_block_forever(api, books, write_state, read_state):
    write_state(books("a.epub"), run_id="dead", heartbeat=time.time())
    uploads.cancel_upload()
    uploads._save_state({**read_state(), "heartbeat": time.time() - 185})
    assert "Resumed uploading 1 files" in uploads.resume_upload()
    join_worker()
    assert "stopping" not in read_state()


def test_cancel_again_if_another_process_was_saving_at_the_same_time(books, write_state, read_state, monkeypatch):
    theirs = write_state(books("a.epub", "b.epub"), run_id="theirs", heartbeat=time.time())
    overwrites = [theirs]

    def other_process_saves(seconds):
        if overwrites:
            uploads._save_state(overwrites.pop())

    monkeypatch.setattr(time, "sleep", other_process_saves)
    uploads.cancel_upload()
    assert read_state()["status"] == "cancelled"
    assert read_state()["run_id"] != "theirs"


def test_worker_cancelled_before_it_starts_confirms(api, books, write_state, read_state):
    write_state(books("a.epub"), run_id="mine", heartbeat=time.time())
    uploads.cancel_upload()
    uploads._upload_worker("mine")
    assert read_state()["status"] == "cancelled"
    assert "stopping" not in read_state()
    assert api.upload.call_count == 0


def test_cancelled_worker_does_not_touch_a_later_run(books, write_state, read_state):
    paths = books("a.epub")
    later = write_state(paths, run_id="later", heartbeat=time.time())
    uploads._confirm_stopped("old", {"pending": [], "uploaded": [{"file": "a.epub"}], "failed": []})
    assert read_state() == later


def test_cancelled_batch_does_not_block_add_directory(api, books, write_state, read_state):
    write_state(["/old.epub"], error="boom")
    assert "cancelled with 1 files pending" in uploads.cancel_upload()  # it was interrupted
    assert "error" not in uploads.upload_status()
    assert "resume_upload" in uploads.upload_status()["hint"]

    books("new.epub")
    assert uploads.add_directory(str(books.root)).startswith("Started uploading 1 files")
    join_worker()
    assert api.sent_files() == ["new.epub"]


@pytest.mark.parametrize("state", [None, {"status": "done"}, {"status": "running"}])
def test_nothing_to_cancel(write_state, read_state, state):
    if state:
        before = write_state([], heartbeat=time.time(), **state)
    assert "Nothing to cancel" in uploads.cancel_upload()
    if state:
        assert read_state() == before


def test_cancel_docstring_warns_about_the_current_file():
    assert "may still finish uploading" in uploads.cancel_upload.__doc__


# --- retry_failed ---

def test_retry_uploads_only_the_failed_files(api, books, read_state):
    paths = books("a.epub", "b.epub", "c.epub")
    api.upload.side_effect = lambda r: httpx.Response(500 if b"b.epub" in r.content else 200, json={"read_id": "r"})
    uploads.add_directory(str(books.root))
    join_worker()
    [failed] = read_state()["failed"]
    assert (failed["file"], failed["path"]) == ("b.epub", paths[1])
    sent = api.upload.call_count

    api.upload.side_effect = api._accept
    assert "Queued 1 failed files" in uploads.retry_failed()
    join_worker()

    state = read_state()
    assert api.sent_files()[sent:] == ["b.epub"]
    assert names(state["uploaded"]) == ["a.epub", "c.epub", "b.epub"]
    assert (state["status"], state["failed"], state["pending"]) == ("done", [], [])
    assert (state["progress"], state["total"]) == ("3/3", 3)


def test_retry_updates_the_progress_before_the_first_upload(api, books, write_state, read_state):
    [path] = books("b.epub")
    write_state([], status="done", total=2, progress="2/2", uploaded=[{"file": "a.epub", "read_id": "r"}],
                failed=[{"file": "b.epub", "path": path, "error": "x"}])
    uploads._upload_pause.clear()
    uploads.retry_failed()
    status = uploads.upload_status()
    assert (status["progress"], status["total"], status["pending"], status["failed"]) == ("1/2", 2, 1, 0)


def test_retry_skips_files_that_did_get_to_the_library(api, books, write_state, read_state):
    a, b = books("a.epub", "b.epub")
    write_state([], status="done", total=2, failed=[
        {"file": "a.epub", "path": a, "error": "timed out"}, {"file": "b.epub", "path": b, "error": "x"},
    ])
    api.titles = ["a"]
    assert "Skipped 1 already in the library" in uploads.retry_failed()
    join_worker()
    assert api.sent_files() == ["b.epub"]
    assert read_state()["progress"] == "2/2"


@pytest.mark.parametrize("status", ["running", "interrupted", "cancelled"])  # a stale "running" is interrupted
def test_retry_includes_the_pending_files(api, books, write_state, read_state, status):
    a, b = books("a.epub", "b.epub")
    write_state([b], status=status, total=2, failed=[{"file": "a.epub", "path": a, "error": "x"}])
    assert "Queued 1 failed files and 1 files that were still pending" in uploads.retry_failed()
    join_worker()
    assert sorted(api.sent_files()) == ["a.epub", "b.epub"]
    assert read_state()["progress"] == "2/2"


def test_retry_keeps_and_reports_entries_without_a_path(api, books, write_state, read_state):
    [path] = books("b.epub")
    old = {"file": "old.epub", "error": "x"}
    write_state([], status="done", total=2, failed=[old, {"file": "b.epub", "path": path, "error": "x"}])

    message = uploads.retry_failed()
    assert "1 failed files stay" in message and "old.epub" in message
    join_worker()
    assert api.sent_files() == ["b.epub"]
    assert read_state()["failed"] == [old]
    assert read_state()["progress"] == "2/2"

    before = read_state()
    message = uploads.retry_failed()
    assert "Nothing to retry" in message and "old.epub" in message
    assert read_state() == before


def test_retry_refuses_while_an_upload_is_running(api, books, write_state, read_state):
    paths = books("a.epub", "b.epub")
    before = write_state(paths[:1], heartbeat=time.time(), failed=[{"file": "b.epub", "path": paths[1], "error": "x"}])
    assert "already in progress" in uploads.retry_failed()
    assert read_state() == before


def test_retry_with_nothing_failed(api, write_state, read_state):
    assert "Nothing to retry" in uploads.retry_failed()
    before = write_state(["/a.epub"])
    message = uploads.retry_failed()
    assert "Nothing to retry" in message and "resume_upload" in message
    assert read_state() == before


def test_retry_backs_off_if_another_process_starts_first(api, books, write_state, read_state):
    paths = books("a.epub")
    write_state([], status="done", run_id="old", failed=[{"file": "a.epub", "path": paths[0], "error": "x"}])

    def other_process_starts(request):
        write_state(paths, run_id="other", heartbeat=time.time())
        return httpx.Response(200, json={"items": []})

    api.books.side_effect = other_process_starts
    assert "Another process" in uploads.retry_failed()
    assert read_state()["run_id"] == "other"
    assert uploads._upload_thread is None


# --- add_directory ---

def test_add_directory_uploads_everything(api, books, read_state):
    books("b.epub", "sub/a.PDF", "notes.txt", ".hidden.epub")
    api.titles = ["b"]
    books("c.epub")

    assert uploads.add_directory(str(books.root)).startswith("Started uploading 2 files")
    join_worker()

    assert read_state()["status"] == "done"
    assert api.sent_files() == ["c.epub", "a.PDF"]


@pytest.mark.parametrize("discard_pending", [False, True])
def test_add_directory_refuses_while_another_process_is_uploading(
    api, books, write_state, read_state, discard_pending
):
    books("new.epub")
    before = write_state(["/a.epub"], heartbeat=time.time())
    assert "already in progress" in uploads.add_directory(str(books.root), discard_pending=discard_pending)
    assert read_state() == before
    assert uploads._upload_thread is None


def test_add_directory_keeps_interrupted_pending_files_unless_discarded(api, books, write_state, read_state):
    books("new.epub")
    before = write_state(["/a.epub", "/b.epub"])

    message = uploads.add_directory(str(books.root))
    assert "2 pending files" in message and "resume_upload" in message and "discard_pending" in message
    assert read_state() == before

    assert uploads.add_directory(str(books.root), discard_pending=True).startswith("Started uploading 1 files")
    join_worker()
    assert names(read_state()["uploaded"]) == ["new.epub"]
    assert api.sent_files() == ["new.epub"]


def test_discard_pending_drops_nothing_if_there_is_nothing_to_upload(api, books, write_state, read_state):
    before = write_state(["/a.epub"])
    assert "No matching files" in uploads.add_directory(str(books.root), discard_pending=True)
    assert read_state() == before


def test_add_directory_stores_absolute_paths(api, books, read_state, monkeypatch, tmp_path):
    [path] = books("a.epub")
    monkeypatch.chdir(tmp_path)
    queued = []
    monkeypatch.setattr(uploads, "_start_worker", lambda state: queued.extend(state["pending"]))
    uploads.add_directory("books")
    assert [os.path.realpath(q) for q in queued] == [os.path.realpath(path)]
    assert os.path.isabs(queued[0])


def test_add_directory_explains_why_there_is_nothing_to_do(api, books):
    [path] = books("a.epub")
    api.titles = ["a"]
    assert "directory not found" in uploads.add_directory(str(books.root / "missing"))
    assert "not a directory" in uploads.add_directory(path)
    assert "No matching files found" in uploads.add_directory(str(books.root), ".pdf")
    assert "No matching files found" in uploads.add_directory(str(books.root), "")
    assert uploads.add_directory(str(books.root)) == "All files already uploaded."
    assert not uploads.STATE_FILE.exists()


@pytest.mark.parametrize("extensions", ["epub,pdf", ".EPUB, PDF", " Epub , .pdf,"])
def test_add_directory_accepts_any_spelling_of_extensions(api, books, extensions):
    books("a.epub", "b.Pdf", "c.txt")
    assert uploads.add_directory(str(books.root), extensions).startswith("Started uploading 2 files")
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
    slow = run_in_thread(uploads.add_url, "https://example.com")
    assert started.wait(5)

    uploads.add_document(path)
    assert not uploads._upload_pause.is_set()

    release.set()
    slow.join(5)
    assert uploads._upload_pause.is_set()


def test_failed_priority_upload_releases_the_queue(api):
    api.upload.side_effect = [httpx.Response(500)]
    with pytest.raises(client.ApiError, match="500"):
        uploads.add_url("https://example.com")
    assert uploads._upload_pause.is_set()
