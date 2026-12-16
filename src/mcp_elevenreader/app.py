"""The FastMCP instance that every tool module registers on, and the annotations they share."""

from mcp.server.fastmcp import FastMCP
from mcp.types import ToolAnnotations

mcp = FastMCP(
    "elevenreader",
    instructions="""
    MCP server for ElevenReader (ElevenLabs text-to-speech reader).

    Key workflows:
    - Find a book: search_reads (by title, author, language or status). Do not use list_all_reads for this
    - Browse library: list_reads (paginated), or list_all_reads only when every book is needed
    - Get details / content: get_read, get_read_content (paginated, continue from next_offset)
    - Add content: add_url (web article), add_document (epub/pdf file), add_directory (bulk upload)
    - Monitor bulk upload: upload_status
    - Stop a bulk upload: cancel_upload
    - Continue a bulk upload that was interrupted or cancelled: resume_upload
    - Upload again the files that failed in a bulk upload: retry_failed
    - Manage library: delete_read, deduplicate, mark_almost_finished
    - Voices & config: list_voices, get_voice, get_config, update_config
    - Account: get_customer (subscription/credits)
    - Collections & bookmarks: get_collections, get_bookmarks
    - Progress: update_progress

    Requires ELEVEN_REFRESH_TOKEN env var (Firebase refresh token from elevenreader.io).
    """,
)

# Hints for the client, which may use them to decide when to ask the user
READ_ONLY = ToolAnnotations(readOnlyHint=True)
WRITE = ToolAnnotations(readOnlyHint=False, destructiveHint=False)
DESTRUCTIVE = ToolAnnotations(readOnlyHint=False, destructiveHint=True)
