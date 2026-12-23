"""The loom-devtools MCP server: the methods of DevtoolsTools, served over stdio.

stdout belongs to the protocol: logs go to stderr.
"""

from __future__ import annotations

from pathlib import Path
from typing import Final

from mcp.server import MCPServer

from loom_devtools.deploy_check import DeployCheckRun
from loom_devtools.index.reader import DevtoolsIndex
from loom_devtools.installation import LoomInstallation
from loom_devtools.tools import DevtoolsTools

SERVER_NAME: Final = "loom-devtools"

_INSTRUCTIONS: Final = (
    "Answers about the installed loom-kernel: its public API, documentation, deploy checks "
    "and upgrade notes. version_mismatch: true means the index describes another version."
)


def build_server(tools: DevtoolsTools) -> MCPServer:
    """An MCP server with one tool per method of *tools*.

    A function, not a method of DevtoolsTools: the SDK registers tools as
    callables on its own server, and DevtoolsTools stays free of ``mcp``.
    """
    server: MCPServer = MCPServer(
        SERVER_NAME,
        version=tools.installation.devtools_version,
        instructions=_INSTRUCTIONS,
        log_level="WARNING",
    )
    for tool in (
        tools.info,
        tools.check,
        tools.explain_check,
        tools.docs_search,
        tools.docs_get,
        tools.upgrade_notes,
        tools.api_search,
        tools.api_get,
    ):
        server.add_tool(tool)
    return server


def serve(workdir: Path) -> None:
    """Serve the tools over stdio, the packaged index open until the client leaves.

    Args:
        workdir: The project ``check`` runs ``loom check`` in.

    Raises:
        DevtoolsIndexError: The packaged index cannot be read.
    """
    with DevtoolsIndex.packaged() as index:
        tools = DevtoolsTools(index, LoomInstallation.read(), DeployCheckRun(workdir))
        build_server(tools).run("stdio")
