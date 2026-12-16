# mcp-elevenreader

> **Listen to any document from Claude or Cursor** — upload epubs/pdfs, manage TTS reading queue and control playback via ElevenLabs ElevenReader.

MCP server for [ElevenReader](https://elevenreader.io) — ElevenLabs text-to-speech reader.

## Quick Start

```bash
# 1. Get refresh token: ElevenReader → F12 Console → copy stsTokenManager.refreshToken
# 2. Run via Claude Code (or add to Claude Desktop config below)
claude mcp add elevenreader -e ELEVEN_REFRESH_TOKEN=your-token -- uvx mcp-elevenreader
# 3. Ask Claude: "List my ElevenReader books"
```

> Works with Claude Code, Claude Desktop, Cursor, Kiro and opencode — see Setup below for JSON configs.

## Setup

### 1. Get refresh token

Open https://elevenreader.io, log in, then run in browser console (F12 → Console):

```javascript
JSON.parse(localStorage.getItem(Object.keys(localStorage).find(k => k.startsWith('firebase:authUser:')))).stsTokenManager.refreshToken
```

The refresh token is long-lived (months). Access tokens are refreshed automatically.

### 2. Connect to Claude Code

```bash
claude mcp add elevenreader -e ELEVEN_REFRESH_TOKEN=your-token -- uvx mcp-elevenreader
```

To make it available in all projects, add to `~/.claude/mcp.json`:

```json
{
  "mcpServers": {
    "elevenreader": {
      "command": "uvx",
      "args": ["mcp-elevenreader"],
      "env": {
        "ELEVEN_REFRESH_TOKEN": "your-token"
      }
    }
  }
}
```

### Other clients (Claude Desktop / Kiro / Cursor)

```json
{
  "mcpServers": {
    "elevenreader": {
      "command": "uvx",
      "args": ["mcp-elevenreader"],
      "env": {
        "ELEVEN_REFRESH_TOKEN": "your-token"
      }
    }
  }
}
```

### opencode

Add to `~/.config/opencode/opencode.json`. Note: opencode uses **`environment`** (not `env`) for MCP server env vars:

```json
{
  "mcp": {
    "elevenreader": {
      "type": "local",
      "enabled": true,
      "command": ["uvx", "mcp-elevenreader"],
      "environment": {
        "ELEVEN_REFRESH_TOKEN": "your-token"
      }
    }
  }
}
```

Config is only read at opencode startup — **quit and restart** opencode after adding. If the token still isn't picked up, check it's under `environment`, not `env`.

## Tools

| Tool | Description |
|------|-------------|
| `list_reads` | List books paginated (10 per page, compact: title, author, progress) |
| `list_all_reads` | Full reading history — all books in compact format |
| `search_reads` | Find books by title, author, language or status (not started, in progress, finished). Ignores case and accents |
| `get_read` | Get full details of a specific read (chapters, progress) |
| `get_read_content` | Get the content of a read one page at a time, as plain text or HTML (`format=html`). Pass `next_offset` as `offset` to continue |
| `add_url` | Add URL for TTS reading |
| `add_document` | Upload epub/pdf file |
| `add_directory` | Upload all books from a directory (background, with retry). `discard_pending=true` drops the pending files of an interrupted upload |
| `upload_status` | Check background upload progress |
| `resume_upload` | Continue a directory upload that was interrupted |
| `delete_read` | Remove from library |
| `deduplicate` | Find copies of the same book (same title, author and size) and delete the extras, keeping the one you have listened to most. Only shows a preview unless `confirm=true`, and then deletes only the copies listed in `read_ids`. Books that share just the title are listed, not deleted |
| `mark_almost_finished` | Mark books at 97%+ progress as finished. Only shows a preview unless `confirm=true` |
| `list_voices` | Available TTS voices |
| `get_voice` | Voice details |
| `get_config` | User settings (voice, speed, font) |
| `update_config` | Change default voice/speed |
| `get_customer` | Subscription info & credits |
| `get_collections` | User collections |
| `get_bookmarks` | Bookmarks for a read |
| `update_progress` | Update listening position |

## Architecture

- **Auth**: Firebase refresh token → short-lived access token (auto-refreshed, thread-safe)
- **Data source**: `/v1/reader/collections/books` endpoint (full history, 345+ books)
- **Caching**: 60s TTL on the book list, invalidated when a book is added (including each file of a bulk upload), deleted, or has its progress changed (`update_progress`, `mark_almost_finished`). The content of the last 3 books opened is kept for 5 minutes
- **Upload queue**: Background thread with retry (3 attempts), rate limiting, pause for priority uploads
- **Thread safety**: Locks on token cache and reads cache

### Upload queue

- `add_directory` uploads one file at a time. Each file is tried up to 3 times and ends up as uploaded or failed; `upload_status` shows the last errors.
- If the server stops during an upload, `upload_status` reports `interrupted` once the last sign of activity is more than 3 minutes old. Nothing restarts by itself: call `resume_upload` to continue.
- The file being sent when the server stopped may already be in the library. `resume_upload` skips pending files whose name matches a title there. If ElevenReader gave the book another title, it is uploaded a second time.
- Only one directory upload runs at a time, including uploads started from other sessions. `add_directory` also refuses to start while an interrupted upload has pending files, unless `discard_pending` is true.

### State file

The queue is saved in `upload_state.json`, shared by all sessions of the same user. The directory is the first of these that applies:

1. `$ELEVENREADER_STATE_DIR`
2. `$XDG_STATE_HOME/mcp-elevenreader`
3. `~/.local/state/mcp-elevenreader`

A file that cannot be parsed is renamed to `upload_state.json.corrupt-<timestamp>` and kept.

## Development

```bash
git clone https://github.com/MIt9/mcp-elevenreader
cd mcp-elevenreader
uv sync
mcp dev src/mcp_elevenreader/server.py
```

Run the tests (the API is mocked, so no token is needed and no request leaves the machine):

```bash
uv run pytest
```

## Requirements

- Python ≥ 3.10
- Dependencies: httpx, mcp

## License

MIT
