"""Entry point. `mcp dev` loads this file by path, so the imports must be absolute."""

# Importing a tool module registers its tools on mcp
from mcp_elevenreader import account, content, library, uploads  # noqa: F401
from mcp_elevenreader.app import mcp


def main():
    mcp.run(transport="stdio")


if __name__ == "__main__":
    main()
