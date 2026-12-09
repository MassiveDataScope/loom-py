"""The documented health-probe gap for a use-case-only MCP server (spec 015, T605).

Pins the operational consequence ``docs/ai/mcp.md`` now states in those words:
under ``ai.remote_clients: optional``, a deployment whose only MCP server is
reached through ``Mcp()`` alone, never through a compiled agent's own ``mcp``
capability, boots successfully and reports ``ok`` even when that server never
connected — ``AgentHost.probe_health`` walks compiled agent plans only
(``_lifecycle.py``), so a use-case-only server's key never reaches
``AgentHealth.checks``. The outage surfaces only on the first call, as
``TOOL_UNAVAILABLE``.

The call goes through ``McpMarkerResolver``, imported from
``loom.ai.execution._handle``: loom publishes no constructor for it, and the
composition root (``loom.composition._ai``) builds it over the host just as
this test does, so no public surface reaches one marker resolved against one
host without composing a whole application.
"""

from __future__ import annotations

import pytest

from loom.ai.abc import McpHandle
from loom.ai.errors import AgentRunError, AgentRunErrorCode
from loom.ai.execution import AgentHost, UseCaseMcpGrant
from loom.ai.execution._handle import McpMarkerResolver
from loom.core.di import LoomContainer
from loom.core.execution import ExecutionScope
from loom.core.identity import Identity
from loom.core.use_case import Mcp
from tests.helpers.agents import (
    CountingMcpClientFactory,
    RefusingMcpClient,
    make_mcp_capability,
    make_mcp_servers,
    scripted_plan,
)
from tests.helpers.ai import CountingEngineProvider, StubDepsFactory, make_ai_config

_AGENT = "triage"
_SERVER = "alpha-tools"


class TestAUseCaseOnlyServerIsLeftOutOfTheProbe:
    """T605: the probe reports what an agent declared, not what a use case reached."""

    async def test_startup_reports_ok_and_the_server_does_not_appear_in_the_checks(
        self,
        deps: StubDepsFactory,
        container: LoomContainer,
        identity: Identity,
    ) -> None:
        client = RefusingMcpClient()
        grant = UseCaseMcpGrant(
            capability=make_mcp_capability(_SERVER, include=("search",)),
            usecase="orders.get_order_status",
            parameter="gateway",
        )
        host = AgentHost(
            plans=[scripted_plan(_AGENT)],
            config=make_ai_config(
                mcp_servers=make_mcp_servers(_SERVER),
                remote_clients="optional",
            ),
            engine_plugin=CountingEngineProvider(),
            deps=deps,
            container=container,
            mcp_client_factory=CountingMcpClientFactory({_SERVER: client}),
            use_case_mcp=(grant,),
        )

        async with host:
            await host.probe_health()
            health = await host.health(_AGENT)

            assert health.status == "ok"
            assert _SERVER not in health.checks

            resolver = McpMarkerResolver(host, observability=None)
            handle = resolver.resolve(Mcp(_SERVER, include=["search"]), McpHandle)
            with ExecutionScope(identity), pytest.raises(AgentRunError) as excinfo:
                await handle.call_untyped("search", {})
            assert excinfo.value.code is AgentRunErrorCode.TOOL_UNAVAILABLE
