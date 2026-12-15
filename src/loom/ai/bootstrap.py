"""Assembly of an agent host from a deployment's ``ai:`` section.

The one path every transport takes from configuration to a live
:class:`~loom.ai.execution.AgentHost`: resolve the engine, load and compile
the artifacts, and hand both to the host, which opens nothing until it is
entered.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping, Sequence
from pathlib import Path
from typing import Any

from loom.ai.abc import AgentEnginePlugin, DepsFactory
from loom.ai.compiler import AgentCompiler
from loom.ai.compiler.phases import compile_mcp_capability
from loom.ai.config import AiConfig
from loom.ai.declarative import DecodedSpec, load_specs
from loom.ai.errors import AgentCompilationError, AgentErrorCode
from loom.ai.execution import AgentHost, UseCaseMcpGrant
from loom.ai.execution._handle import AgentMarkerResolver, McpMarkerResolver
from loom.ai.registry import (
    configure_engine_mcp_connect_timeout,
    engine_client_factories,
    engine_native_tool_support,
    engine_supported_kinds,
)
from loom.core.di import LoomContainer
from loom.core.identity import Identity
from loom.core.stores.sql.config import SqlConfig
from loom.core.use_case.registry import UseCaseRegistry

__all__ = [
    "AgentCompilationError",
    "AgentErrorCode",
    "AgentMarkerResolver",
    "AiConfig",
    "McpMarkerResolver",
    "UseCaseMcpGrant",
    "build_agent_host",
    "compile_mcp_capability",
]


class _NoDependencies(DepsFactory):
    """Dependency factory of a host whose agents reach no application service."""

    def build(
        self,
        identity: Identity,
        container: LoomContainer,
        state: Mapping[str, Any] | None = None,
    ) -> object:
        return None


def build_agent_host(
    config: AiConfig,
    *,
    root: Path | str,
    names: Collection[str] | None = None,
    specs: Sequence[str] | None = None,
    engine_plugin: AgentEnginePlugin,
    registry: UseCaseRegistry | None = None,
    container: LoomContainer | None = None,
    deps: DepsFactory | None = None,
    sql: SqlConfig | None = None,
    use_case_mcp: Sequence[UseCaseMcpGrant] = (),
) -> AgentHost:
    """Compile the declared artifacts and build the host that serves them.

    Compilation is offline and complete: every issue of every artifact is
    reported at once. No client opens until the returned host is entered.

    Args:
        config: Parsed ``ai:`` section.
        root: Directory the artifact globs are resolved against; no glob may
            leave it.
        names: Agents to serve; ``None`` serves every artifact found.
        specs: Artifact globs replacing ``config.specs``.
        engine_plugin: Engine plugin to build engines with, already resolved:
            :meth:`~loom.ai.config.AiConfig.resolve_engine_plugin` gives the one
            ``config.engine`` names.
        registry: Use cases ``usecase`` grants and hooks resolve against;
            empty when omitted.
        container: Application container engines resolve services from;
            empty when omitted.
        deps: Per-invocation dependency factory; when omitted every run gets
            no dependency bundle.
        sql: Data-layer configuration ``sql`` grants resolve against.
        use_case_mcp: Compiled ``Mcp()`` marker grants of the application's
            use cases.

    Returns:
        The host, not yet entered.

    Raises:
        AgentCompilationError: When a glob leaves *root* or an artifact does
            not compile.
    """
    configure_engine_mcp_connect_timeout(engine_plugin, config.startup_timeout_ms / 1000)
    mcp_factory, a2a_factory = engine_client_factories(engine_plugin)
    compiler = AgentCompiler(
        config=config,
        registry=registry or UseCaseRegistry.build([]),
        supported_kinds=engine_supported_kinds(engine_plugin, config.engine),
        sql=sql,
        native_tools=engine_native_tool_support(engine_plugin),
    )
    decoded = load_specs(config.specs if specs is None else specs, root=root)
    plans = compiler.compile_all(_named(decoded, names))
    return AgentHost(
        plans=plans,
        config=config,
        engine_plugin=engine_plugin,
        deps=deps or _NoDependencies(),
        container=container or LoomContainer(),
        sql_config=sql,
        mcp_client_factory=mcp_factory,
        a2a_client_factory=a2a_factory,
        use_case_mcp=use_case_mcp,
    )


def _named(
    decoded: Sequence[DecodedSpec], names: Collection[str] | None
) -> tuple[DecodedSpec, ...]:
    if names is None:
        return tuple(decoded)
    return tuple(item for item in decoded if item.spec.name in names)
