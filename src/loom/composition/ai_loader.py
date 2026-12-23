"""Load the AI island through a typed interface without importing it eagerly."""

from __future__ import annotations

from typing import TYPE_CHECKING, Protocol, cast

from loom.core.plugins.optional import import_optional

if TYPE_CHECKING:
    from collections.abc import Collection, Mapping, Sequence
    from pathlib import Path

    from loom.ai import config, errors, execution
    from loom.ai.abc import AgentEnginePlugin, DepsFactory
    from loom.ai.compiler import CompiledMcpCapability
    from loom.ai.execution import _handle
    from loom.core.di.container import LoomContainer
    from loom.core.stores.sql import SqlConfig
    from loom.core.use_case.registry import UseCaseRegistry


class AiIsland(Protocol):
    """The host, marker resolution, and compiler operations published by the island."""

    AiConfig: type[config.AiConfig]
    AgentMarkerResolver: type[_handle.AgentMarkerResolver]
    McpMarkerResolver: type[_handle.McpMarkerResolver]
    AgentCompilationError: type[errors.AgentCompilationError]
    AgentErrorCode: type[errors.AgentErrorCode]
    UseCaseMcpGrant: type[execution.UseCaseMcpGrant]

    def build_agent_host(
        self,
        config: config.AiConfig,
        *,
        root: Path | str,
        names: Collection[str] | None = None,
        specs: Sequence[str] | None = None,
        engine_plugin: AgentEnginePlugin,
        registry: UseCaseRegistry | None = None,
        container: LoomContainer | None = None,
        deps: DepsFactory | None = None,
        sql: SqlConfig | None = None,
        use_case_mcp: Sequence[execution.UseCaseMcpGrant] = (),
    ) -> execution.AgentHost: ...

    def compile_mcp_capability(
        self,
        server_name: str,
        *,
        include: tuple[str, ...],
        exclude: tuple[str, ...],
        servers: Mapping[str, config.McpServerConfig],
        component: str,
    ) -> tuple[CompiledMcpCapability | None, list[errors.AgentCompilationIssue]]: ...


def ai_island() -> AiIsland:
    """Load the AI island.

    Raises:
        MissingExtraError: When the AI island's dependencies are unavailable.
    """
    return cast(AiIsland, import_optional("loom.ai.bootstrap", extra="ai-pydantic"))


__all__ = ["AiIsland", "ai_island"]
