"""Voices, user config, subscription, collections and bookmarks."""

from mcp_elevenreader.app import READ_ONLY, WRITE, mcp
from mcp_elevenreader.client import _check, _client, _encode_read_id


@mcp.tool(annotations=READ_ONLY)
def list_voices() -> dict:
    """List available voices for reading."""
    with _client() as c:
        r = c.get("/v1/reader/voices")
        _check(r)
        return r.json()


@mcp.tool(annotations=READ_ONLY)
def get_voice(voice_id: str) -> dict:
    """Get details of a specific voice."""
    with _client() as c:
        r = c.get(f"/v1/reader/voices/{voice_id}")
        _check(r)
        return r.json()


@mcp.tool(annotations=READ_ONLY)
def get_config() -> dict:
    """Get user config (default voice, speed, font size, etc.)."""
    with _client() as c:
        r = c.get("/v1/reader/user_config")
        _check(r)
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
        _check(r)
        return r.json()


@mcp.tool(annotations=READ_ONLY)
def get_customer() -> dict:
    """Get subscription info: plan, credits, billing."""
    with _client() as c:
        r = c.get("/v1/reader/customer")
        _check(r)
        return r.json()


@mcp.tool(annotations=READ_ONLY)
def get_collections() -> dict:
    """List user collections."""
    with _client() as c:
        r = c.get("/v1/reader/collections")
        _check(r)
        return r.json()


@mcp.tool(annotations=READ_ONLY)
def get_bookmarks(read_id: str) -> list:
    """Get bookmarks for a specific read."""
    with _client() as c:
        r = c.get(f"/v1/reader/bookmarks/{_encode_read_id(read_id)}")
        _check(r)
        return r.json()
