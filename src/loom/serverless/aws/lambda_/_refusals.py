"""What a Lambda entry point refuses to compose, so nothing it cannot serve disappears silently."""

from __future__ import annotations

from collections.abc import Mapping

from loom.core.config import ConfigSection
from loom.core.config.errors import ConfigError

COMPONENT = "LambdaRuntime"
"""The runtime refusals and composition errors name."""
_STDIO = "stdio"
"""The MCP transport that runs a server as a subprocess, which a frozen function cannot keep."""


class LambdaUnservedConfigError(ConfigError):
    """Raised when the configuration declares something a Lambda runtime does not serve.

    Raised by the recipe, before anything opens.

    Attributes:
        key: The configuration key of the unserved declaration.
    """

    def __init__(self, key: str, message: str) -> None:
        super().__init__(f"{key}: {message}")
        self.key = key


def _written_transports(servers: object) -> dict[str, object]:
    """The transport of each server of ``ai.mcp_servers`` as written, by name."""
    if not isinstance(servers, dict):
        return {}
    return {
        name: server.get("transport")
        for name, server in servers.items()
        if isinstance(server, dict)
    }


def _refuse_stdio(transports: Mapping[str, object]) -> None:
    """Refuse the first server of *transports*, by name, spoken to over stdio."""
    for name, transport in transports.items():
        if transport == _STDIO:
            raise LambdaUnservedConfigError(
                f"{ConfigSection.AI}.mcp_servers.{name}.transport",
                f"{COMPONENT} cannot run an MCP server over stdio: a frozen function keeps "
                "no subprocess. Reach the server over http, or serve it with FastAPIRuntime.",
            )
