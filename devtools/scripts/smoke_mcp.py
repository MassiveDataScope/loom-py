"""Smoke check of an installed loom-devtools, as CI runs it after installing the wheels.

Starts ``loom devtools mcp`` through the ``loom`` command next to the running
Python, in an empty directory, lists the tools with an MCP client and asks
``info`` which versions it serves. Exits with 1 when the eight tools are not
there or the packaged index describes another loom-kernel version.

    <environment>/bin/python -I devtools/scripts/smoke_mcp.py
"""

from __future__ import annotations

import sys
import tempfile
from pathlib import Path
from typing import Any, Final

import anyio
from mcp import Client, StdioServerParameters

TOOL_NAMES: Final = (
    "info",
    "check",
    "explain_check",
    "docs_search",
    "docs_get",
    "upgrade_notes",
    "api_search",
    "api_get",
)


async def served_tools_and_info() -> tuple[list[str], dict[str, Any]]:
    """The names of the tools the installed server lists, and what its ``info`` answers."""
    loom = Path(sys.executable).with_name("loom")
    with tempfile.TemporaryDirectory() as project:
        server = StdioServerParameters(command=str(loom), args=["devtools", "mcp"], cwd=project)
        async with Client(server) as client:
            names = [tool.name for tool in (await client.list_tools()).tools]
            info = await client.call_tool("info", {})
    return names, info.structured_content or {}


def failure_of(names: list[str], info: dict[str, Any]) -> str | None:
    """Why the smoke fails, or None when the server lists the eight tools for its own version."""
    if tuple(names) != TOOL_NAMES:
        return f"expected the tools {', '.join(TOOL_NAMES)}"
    if info.get("version_mismatch") is not False:
        return "the packaged index describes another loom-kernel version"
    return None


def main() -> int:
    names, info = anyio.run(served_tools_and_info)
    print(f"tools: {', '.join(names)}")
    print(f"info: loom-kernel {info.get('loom_version')}, index {info.get('index_loom_version')}")
    failure = failure_of(names, info)
    if failure is not None:
        print(failure, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
