"""Start-up tolerance of the remote clients (``ai.remote_clients``, F3).

Declaring an ``mcp`` or ``a2a`` grant used to make network reachability a
start-up requirement: an application could not boot offline and its start-up
tests became integration tests. ``ai.remote_clients: optional`` drops a
**connection** failure to a warning instead, with three carve-outs this module
pins one by one:

* a missing client factory is a wiring bug, not an offline network, and stays
  fatal under both values;
* tool-filter verification keeps failing closed for the servers that did open,
  which is why the pass gets a fresh budget rather than the one an unreachable
  server exhausted;
* nothing becomes lazy: a run still connects on its own, exactly as on master.

Every dependency is a local stub: no network, no credential, no token.
"""

from __future__ import annotations

import asyncio
import logging
from contextlib import AbstractAsyncContextManager

import pytest

from loom.ai.abc import McpSession
from loom.ai.compiler import AgentPlan, CompiledA2ACapability
from loom.ai.errors import AgentCompilationError, AgentErrorCode
from loom.ai.event import AiEvent, AiKey
from loom.core.identity import Identity
from loom.core.log_names import LogField
from loom.testing import make
from tests.helpers.agent_apps import RemoteHostFactory
from tests.helpers.agents import (
    RecordingMcpSession,
    RefusingMcpClient,
    StubMcpClient,
    make_mcp_capability,
    scripted_plan,
)
from tests.helpers.loggers import CapturedLog

_SERVER_A = "alpha-tools"
_SERVER_B = "beta-tools"
_REMOTE = "translations"
_AGENT = "analyst"

_LOGGER = "loom.ai.execution._lifecycle"
_REFUSED = "connection refused by https://alpha-tools.internal/mcp"

_MISSING_MCP_FACTORY = "no MCP client factory is configured"
_MISSING_A2A_FACTORY = "no A2A client factory is configured"

_A2A_GRANT = make(CompiledA2ACapability, agent=_REMOTE, url=f"https://{_REMOTE}.internal/a2a")


class TestRequiredStartup:
    """``required`` is today's behaviour, byte for byte (AC6)."""

    async def test_aborts_when_the_mcp_server_refuses_the_connection(
        self, remote_host: RemoteHostFactory
    ) -> None:
        """A refused MCP connection still aborts start-up with its stable code."""
        host = remote_host(
            scripted_plan(_AGENT, capabilities=(make_mcp_capability(_SERVER_A),)),
            mcp_clients={_SERVER_A: RefusingMcpClient(_REFUSED)},
        )

        with pytest.raises(AgentCompilationError) as failure:
            await host.__aenter__()

        assert AgentErrorCode.MCP_SERVER_UNREACHABLE in {
            issue.code for issue in failure.value.issues
        }

    async def test_aborts_when_the_a2a_agent_refuses_the_connection(
        self, remote_host: RemoteHostFactory
    ) -> None:
        """A refused A2A connection still aborts start-up with its stable code."""
        host = remote_host(
            scripted_plan(_AGENT, capabilities=(_A2A_GRANT,)),
            a2a_clients={_REMOTE: RefusingMcpClient(_REFUSED)},
        )

        with pytest.raises(AgentCompilationError) as failure:
            await host.__aenter__()

        assert AgentErrorCode.A2A_AGENT_UNREACHABLE in {
            issue.code for issue in failure.value.issues
        }

    async def test_aborts_when_the_connection_hangs(
        self, lifecycle_log: list[str], remote_host: RemoteHostFactory
    ) -> None:
        """A hang past the budget still aborts start-up under ``required`` (AC8)."""
        host = remote_host(
            scripted_plan(_AGENT, capabilities=(make_mcp_capability(_SERVER_A),)),
            mcp_clients={_SERVER_A: StubMcpClient.hanging(_SERVER_A, lifecycle_log)},
            startup_timeout_ms=50,
        )

        budget = asyncio.timeout(0.5)

        with pytest.raises(AgentCompilationError) as failure:
            async with budget:
                await host.__aenter__()

        assert AgentErrorCode.MCP_SERVER_UNREACHABLE in {
            issue.code for issue in failure.value.issues
        }


class TestOptionalStartup:
    """``optional`` drops a connection failure to a warning (AC7)."""

    async def test_starts_when_the_mcp_server_refuses_the_connection(
        self, remote_host: RemoteHostFactory
    ) -> None:
        """The host boots with no network behind the declared grant."""
        host = remote_host(
            scripted_plan(_AGENT, capabilities=(make_mcp_capability(_SERVER_A),)),
            mcp_clients={_SERVER_A: RefusingMcpClient(_REFUSED)},
            remote_clients="optional",
        )

        async with host:
            assert host.has_agent(_AGENT)

    async def test_starts_when_the_a2a_agent_refuses_the_connection(
        self, remote_host: RemoteHostFactory
    ) -> None:
        """The tolerance covers the A2A clients too, not only MCP."""
        host = remote_host(
            scripted_plan(_AGENT, capabilities=(_A2A_GRANT,)),
            a2a_clients={_REMOTE: RefusingMcpClient(_REFUSED)},
            remote_clients="optional",
        )

        async with host:
            assert host.has_agent(_AGENT)

    async def test_warns_naming_the_server_when_tolerating_the_failure(
        self,
        remote_host: RemoteHostFactory,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """A tolerated failure is a WARNING carrying the code and the server."""
        host = remote_host(
            scripted_plan(_AGENT, capabilities=(make_mcp_capability(_SERVER_A),)),
            mcp_clients={_SERVER_A: RefusingMcpClient(_REFUSED)},
            remote_clients="optional",
        )

        with caplog.at_level(logging.WARNING, logger=_LOGGER):
            async with host:
                pass

        assert CapturedLog(caplog).events == [
            (
                AiEvent.REMOTE_CLIENT_SKIPPED,
                {
                    AiKey.CONFIG_PATH: _SERVER_A,
                    LogField.ERROR_CODE: AgentErrorCode.MCP_SERVER_UNREACHABLE,
                },
            )
        ]

    async def test_does_not_log_the_address_in_the_warning_when_tolerating_the_failure(
        self,
        remote_host: RemoteHostFactory,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """The transport's reason can carry a URL, so no record at any level repeats it."""
        host = remote_host(
            scripted_plan(_AGENT, capabilities=(make_mcp_capability(_SERVER_A),)),
            mcp_clients={_SERVER_A: RefusingMcpClient(_REFUSED)},
            remote_clients="optional",
        )

        with caplog.at_level(logging.DEBUG, logger=_LOGGER):
            async with host:
                pass

        assert _REFUSED not in CapturedLog(caplog).rendered_text, (
            "the transport's reason reached the logs"
        )

    async def test_reports_the_dependency_unavailable_after_the_first_probe(
        self,
        remote_host: RemoteHostFactory,
    ) -> None:
        """The health probe names the missing dependency once its first pass ran."""
        host = remote_host(
            scripted_plan(_AGENT, capabilities=(make_mcp_capability(_SERVER_A),)),
            mcp_clients={_SERVER_A: RefusingMcpClient(_REFUSED)},
            remote_clients="optional",
        )

        async with host:
            await host.probe_health()
            health = await host.health(_AGENT)

        assert health.checks[f"mcp:{_SERVER_A}"] == "unavailable"

    async def test_closes_the_opened_clients_when_tolerating_a_failure(
        self, lifecycle_log: list[str], remote_host: RemoteHostFactory
    ) -> None:
        """The clients that did open are still closed on exit."""
        clients: dict[str, AbstractAsyncContextManager[McpSession]] = {
            _SERVER_A: RefusingMcpClient(_REFUSED),
            _SERVER_B: StubMcpClient(
                label=_SERVER_B, session=RecordingMcpSession(), log=lifecycle_log
            ),
        }
        plan = scripted_plan(
            _AGENT,
            capabilities=(make_mcp_capability(_SERVER_A), make_mcp_capability(_SERVER_B)),
        )
        host = remote_host(
            plan,
            mcp_clients=clients,
            remote_clients="optional",
        )

        async with host:
            pass

        assert lifecycle_log == [f"open:{_SERVER_B}", f"close:{_SERVER_B}"]


class TestBudgetAfterTolerating:
    """The filter pass gets a fresh budget, and still fails closed (AC8)."""

    @staticmethod
    def _mixed_plan(
        *, list_delay_ms: int
    ) -> tuple[AgentPlan, dict[str, StubMcpClient], RecordingMcpSession]:
        """One hanging server plus one opened server carrying a declared filter."""
        log: list[str] = []
        session = RecordingMcpSession(tools=("alpha",), list_delay_ms=list_delay_ms)
        clients = {
            _SERVER_A: StubMcpClient.hanging(_SERVER_A, log),
            _SERVER_B: StubMcpClient(label=_SERVER_B, session=session, log=log),
        }
        plan = scripted_plan(
            _AGENT,
            capabilities=(
                make_mcp_capability(_SERVER_A),
                make_mcp_capability(_SERVER_B, include=("alpha",)),
            ),
        )
        return plan, clients, session

    async def test_checks_the_opened_servers_filter_when_another_hangs(
        self, remote_host: RemoteHostFactory
    ) -> None:
        """The hang spent the shared budget; the opened server's filter is still checked."""
        plan, clients, session = self._mixed_plan(list_delay_ms=0)
        host = remote_host(
            plan,
            mcp_clients=clients,
            remote_clients="optional",
            startup_timeout_ms=50,
        )

        async with asyncio.timeout(1.0):
            async with host:
                listed = session.listed

        assert listed == 1, "the opened server's tools were never listed"

    async def test_aborts_when_the_opened_servers_listing_expires(
        self, remote_host: RemoteHostFactory
    ) -> None:
        """A connected server whose own listing times out still fails closed."""
        plan, clients, _session = self._mixed_plan(list_delay_ms=200)
        host = remote_host(
            plan,
            mcp_clients=clients,
            remote_clients="optional",
            startup_timeout_ms=50,
        )

        budget = asyncio.timeout(1.0)

        with pytest.raises(AgentCompilationError) as failure:
            async with budget:
                await host.__aenter__()

        assert AgentErrorCode.MCP_SERVER_UNREACHABLE in {
            issue.code for issue in failure.value.issues
        }
        assert _SERVER_B in str(failure.value)

    async def test_aborts_when_it_hangs_and_the_mode_is_required(
        self, remote_host: RemoteHostFactory
    ) -> None:
        """The same mixed hang still aborts start-up under ``required``."""
        plan, clients, _session = self._mixed_plan(list_delay_ms=0)
        host = remote_host(
            plan,
            mcp_clients=clients,
            startup_timeout_ms=50,
        )

        budget = asyncio.timeout(1.0)

        with pytest.raises(AgentCompilationError) as failure:
            async with budget:
                await host.__aenter__()

        assert AgentErrorCode.MCP_SERVER_UNREACHABLE in {
            issue.code for issue in failure.value.issues
        }
        assert _SERVER_A in str(failure.value)


class TestDownServerFilter:
    """FR-025 is waived only for the servers that never connected (AC9)."""

    async def test_starts_when_the_filter_points_at_a_down_server(
        self, remote_host: RemoteHostFactory
    ) -> None:
        """A filter on a server that never opened does not fail start-up."""
        host = remote_host(
            scripted_plan(_AGENT, capabilities=(make_mcp_capability(_SERVER_A, include=("x",)),)),
            mcp_clients={_SERVER_A: RefusingMcpClient(_REFUSED)},
            remote_clients="optional",
        )

        async with host:
            assert host.has_agent(_AGENT)

    async def test_runs_the_agent_when_its_other_servers_opened(
        self,
        lifecycle_log: list[str],
        remote_host: RemoteHostFactory,
        identity: Identity,
    ) -> None:
        """An agent whose other servers opened still serves runs."""
        clients: dict[str, AbstractAsyncContextManager[McpSession]] = {
            _SERVER_A: RefusingMcpClient(_REFUSED),
            _SERVER_B: StubMcpClient(
                label=_SERVER_B,
                session=RecordingMcpSession(tools=("alpha",)),
                log=lifecycle_log,
            ),
        }
        plan = scripted_plan(
            _AGENT,
            capabilities=(
                make_mcp_capability(_SERVER_A, include=("x",)),
                make_mcp_capability(_SERVER_B, include=("alpha",)),
            ),
        )
        host = remote_host(
            plan,
            mcp_clients=clients,
            remote_clients="optional",
        )

        async with host:
            result = await host.run(_AGENT, "question", identity=identity)

        assert result.output == {"answer": "42"}


class TestMissingFactory:
    """A missing client factory is a wiring bug and stays fatal (AC10)."""

    @pytest.mark.parametrize("remote_clients", ["required", "optional"])
    async def test_aborts_when_the_mcp_factory_is_missing(
        self, remote_host: RemoteHostFactory, remote_clients: str
    ) -> None:
        """An ``mcp`` grant with no factory aborts under both values."""
        host = remote_host(
            scripted_plan(_AGENT, capabilities=(make_mcp_capability(_SERVER_A),)),
            remote_clients=remote_clients,
            mcp_clients=None,
        )

        with pytest.raises(AgentCompilationError) as failure:
            await host.__aenter__()

        assert _MISSING_MCP_FACTORY in str(failure.value)

    @pytest.mark.parametrize("remote_clients", ["required", "optional"])
    async def test_aborts_when_the_a2a_factory_is_missing(
        self, remote_host: RemoteHostFactory, remote_clients: str
    ) -> None:
        """An ``a2a`` grant with no factory aborts under both values."""
        host = remote_host(
            scripted_plan(_AGENT, capabilities=(_A2A_GRANT,)),
            remote_clients=remote_clients,
            a2a_clients=None,
        )

        with pytest.raises(AgentCompilationError) as failure:
            await host.__aenter__()

        assert _MISSING_A2A_FACTORY in str(failure.value)

    async def test_distinguishes_a_missing_factory_from_a_failed_connection(
        self, remote_host: RemoteHostFactory
    ) -> None:
        """The wiring bug is reported apart from the tolerated connection failure."""
        plan = scripted_plan(
            _AGENT,
            capabilities=(make_mcp_capability(_SERVER_A), _A2A_GRANT),
        )
        host = remote_host(
            plan,
            mcp_clients={_SERVER_A: RefusingMcpClient(_REFUSED)},
            remote_clients="optional",
            a2a_clients=None,
        )

        with pytest.raises(AgentCompilationError) as failure:
            await host.__aenter__()

        issues = failure.value.issues
        assert {issue.code for issue in issues} == {AgentErrorCode.A2A_AGENT_UNREACHABLE}
        assert _MISSING_A2A_FACTORY in str(failure.value)
        assert _REFUSED not in str(failure.value)


class TestRunningWithoutAStartupClient:
    """Nothing becomes lazy: the run path is untouched (AC11)."""

    async def test_runs_when_the_server_did_not_open_at_startup(
        self,
        lifecycle_log: list[str],
        remote_host: RemoteHostFactory,
        identity: Identity,
    ) -> None:
        """A run against a never-opened server behaves exactly as on master.

        The engine builds its own toolset and connects on its own, so the run
        never reads the start-up session and the start-up client is not
        reopened. Pinned here so a change to it is a decision, not a surprise.
        """
        client = RefusingMcpClient(_REFUSED)
        host = remote_host(
            scripted_plan(_AGENT, capabilities=(make_mcp_capability(_SERVER_A),)),
            mcp_clients={_SERVER_A: client},
            remote_clients="optional",
        )

        async with host:
            result = await host.run(_AGENT, "question", identity=identity)

        assert result.output == {"answer": "42"}
        assert lifecycle_log == []
