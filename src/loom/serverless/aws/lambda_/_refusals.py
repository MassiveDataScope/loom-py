"""What a Lambda entry point refuses to compose, so nothing it cannot serve disappears silently."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Self

from loom.core.config import ConfigSection
from loom.core.config.errors import ConfigError

if TYPE_CHECKING:
    from loom.ai.config import AiConfig
    from loom.core.config import ConfigContext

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


@dataclass(frozen=True, slots=True)
class McpTransports:
    """The transport of each server of ``ai.mcp_servers``, by server name."""

    by_server: Mapping[str, object]

    @classmethod
    def written_in(cls, config: ConfigContext) -> Self:
        """Read the transports as written, before discovery or interpolation."""
        servers = config.raw(f"{ConfigSection.AI}.mcp_servers")
        if not isinstance(servers, dict):
            return cls({})
        return cls(
            {
                name: server.get("transport")
                for name, server in servers.items()
                if isinstance(server, dict)
            }
        )

    @classmethod
    def resolved_in(cls, ai: AiConfig) -> Self:
        """Read the transports from the decoded AI configuration."""
        return cls({name: server.transport for name, server in ai.mcp_servers.items()})

    def refuse_stdio(self) -> None:
        """Raise for the first server that uses a stdio transport."""
        for name, transport in self.by_server.items():
            if transport == _STDIO:
                raise LambdaUnservedConfigError(
                    f"{ConfigSection.AI}.mcp_servers.{name}.transport",
                    f"{COMPONENT} cannot run an MCP server over stdio: a frozen function keeps "
                    "no subprocess. Reach the server over http, or serve it with FastAPIRuntime.",
                )
