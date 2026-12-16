"""How the modules fit together, and whether conftest isolates the state that they really use."""

import asyncio
import importlib
import json
import os
import pkgutil
import subprocess
import sys
from pathlib import Path

import pytest
from respx.models import AllMockedAssertionError

import mcp_elevenreader
from mcp_elevenreader import account, client, server, uploads

TOOLS = {
    "add_directory", "add_document", "add_url", "cancel_upload", "deduplicate", "delete_read", "get_bookmarks",
    "get_collections", "get_config", "get_customer", "get_read", "get_read_content", "get_voice", "list_all_reads",
    "list_reads", "list_voices", "mark_almost_finished", "resume_upload", "retry_failed", "search_reads",
    "update_config", "update_progress", "upload_status",
}

# Everything that conftest replaces, and the only module that may have it
STATE_OWNERS = {
    "_token_cache": "client",
    "_http_client": "client",
    "_reads_cache": "library",
    "_content_cache": "content",
    "STATE_FILE": "uploads",
    "_upload_thread": "uploads",
    "_upload_pause": "uploads",
    "_priority_uploads": "uploads",
}


# --- Registration ---

LOAD_BY_NAME = "from mcp_elevenreader.server import mcp"
LOAD_BY_PATH = f"""
import importlib.util
spec = importlib.util.spec_from_file_location("server_module", {server.__file__!r})
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
mcp = module.mcp
"""


@pytest.mark.parametrize("load", [LOAD_BY_NAME, LOAD_BY_PATH], ids=["by name", "by path, as mcp dev does"])
def test_server_registers_every_tool(load):
    # In a new process, because here the tests have already imported every module
    code = f"{load}\nimport asyncio, json\nprint(json.dumps([t.name for t in asyncio.run(mcp.list_tools())]))"
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=60)
    assert result.returncode == 0, result.stderr
    names = json.loads(result.stdout)
    assert len(names) == 23
    assert set(names) == TOOLS


# --- Safety of the test setup ---

def test_each_piece_of_state_is_in_a_single_module():
    """A copy made with "from x import _state" would escape the isolation of conftest."""
    modules = [m.name for m in pkgutil.iter_modules(mcp_elevenreader.__path__)]
    assert "uploads" in modules
    found = {
        name: [m for m in modules if hasattr(importlib.import_module(f"mcp_elevenreader.{m}"), name)]
        for name in STATE_OWNERS
    }
    assert found == {name: [owner] for name, owner in STATE_OWNERS.items()}


def test_state_file_is_written_inside_tmp_path(tmp_path, books):
    outside = Path(os.environ["ELEVENREADER_STATE_DIR"])
    before = sorted(outside.glob("*"))
    books("a.epub")

    uploads.add_directory(str(books.root))

    assert uploads.STATE_FILE.resolve().is_relative_to(tmp_path.resolve())
    assert [p.name for p in tmp_path.rglob("upload_state.json")] == ["upload_state.json"]
    assert sorted(outside.glob("*")) == before


def test_unmocked_requests_of_the_server_fail():
    with client._client() as c, pytest.raises(AllMockedAssertionError):
        c.get("/v1/not-mocked")
    with pytest.raises(AllMockedAssertionError):
        account.get_customer()


def test_tools_called_through_mcp_use_the_isolated_state(api, tmp_path, books):
    books("a.epub")
    asyncio.run(server.mcp.call_tool("add_directory", {"dir_path": str(books.root)}))
    uploads._upload_thread.join(10)
    assert api.sent_files() == ["a.epub"]
    assert json.loads((tmp_path / "state" / "upload_state.json").read_text(encoding="utf-8"))["status"] == "done"
