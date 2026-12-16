import json
import os
import tempfile
import threading
import time

import httpx
import pytest
import respx

# Set before the import and never restored, so that even code running outside
# a test cannot see the real token or the real state file
os.environ["ELEVEN_REFRESH_TOKEN"] = "fake-refresh-token"
os.environ["ELEVENREADER_STATE_DIR"] = os.path.join(tempfile.gettempdir(), "mcp-elevenreader-tests")

from mcp_elevenreader import client, content, library, uploads  # noqa: E402

API = "https://api.elevenlabs.io"
TOKEN_URL = "https://securetoken.googleapis.com/v1/token"


class Api:
    """The mocked API: tests change the library and the upload responses through it."""

    def __init__(self, router: respx.Router):
        self.router = router
        self.titles: list[str] = []
        self.token = router.post(url__startswith=TOKEN_URL).mock(
            return_value=httpx.Response(200, json={"id_token": "fake-access-token", "expires_in": "3600"})
        )
        self.books = router.get(f"{API}/v1/reader/collections/books").mock(side_effect=self._books)
        self.upload = router.post(f"{API}/v1/reader/reads/add/v2").mock(side_effect=self._accept)

    def _books(self, request):
        return httpx.Response(200, json={"items": [{"read_id": f"lib-{t}", "title": t} for t in self.titles]})

    def _accept(self, request):
        return httpx.Response(200, json={"read_id": f"new-{self.upload.call_count}"})

    def sent_files(self) -> list[str]:
        """File names of the upload requests, in order."""
        return [c.request.content.split(b'filename="')[1].split(b'"')[0].decode() for c in self.upload.calls]


@pytest.fixture(autouse=True)
def api(monkeypatch, tmp_path):
    """Isolate every test from the real API, the real state file, and the other tests."""
    monkeypatch.setenv("ELEVEN_REFRESH_TOKEN", "fake-refresh-token")
    monkeypatch.setattr(uploads, "STATE_FILE", tmp_path / "state" / "upload_state.json")
    (tmp_path / "state").mkdir()

    monkeypatch.setattr(client, "_token_cache", {"access_token": None, "expires_at": 0})
    monkeypatch.setattr(library, "_reads_cache", {"data": None, "expires_at": 0})
    monkeypatch.setattr(content, "_content_cache", {})
    monkeypatch.setattr(uploads, "_upload_thread", None)
    monkeypatch.setattr(client, "_http_client", None)
    monkeypatch.setattr(uploads, "_priority_uploads", 0)
    pause = threading.Event()
    pause.set()
    monkeypatch.setattr(uploads, "_upload_pause", pause)
    monkeypatch.setattr(time, "sleep", lambda seconds: None)

    # Any request without a route raises instead of reaching the network
    with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        yield Api(router)
        # The worker must not outlive the mock
        pause.set()
        join_worker()
    if client._http_client:
        client._http_client.close()


def join_worker():
    if uploads._upload_thread:
        uploads._upload_thread.join(timeout=10)
        assert not uploads._upload_thread.is_alive(), "upload worker did not finish"


@pytest.fixture
def books(tmp_path):
    """Create book files and return their paths."""
    root = tmp_path / "books"
    root.mkdir()

    def create(*names):
        paths = []
        for name in names:
            path = root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(b"book " + name.encode())
            paths.append(str(path))
        return paths

    create.root = root
    return create


@pytest.fixture
def write_state():
    def write(pending, status="running", **extra):
        state = {
            "status": status,
            "total": len(pending),
            "pending": pending,
            "uploaded": [],
            "failed": [],
            **extra,
        }
        uploads.STATE_FILE.write_text(json.dumps(state), encoding="utf-8")
        return state

    return write


@pytest.fixture
def read_state():
    return lambda: json.loads(uploads.STATE_FILE.read_text(encoding="utf-8"))
