"""End-to-end MCP over stdio: a real child process, filtered, called and reaped.

The HTTPS module proves the protocol; this one proves the transport. Both drive
the real compiler, the real provider and the real client factory, so what is
under test is loom's wiring and not a stub of it.
"""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from loom.ai.declarative import McpCapability
from loom.ai.errors import AgentCompilationError, AgentErrorCode
from loom.core.identity import Identity
from tests.helpers.agent_apps import StdioHostFactory
from tests.helpers.agents import CANARY, STDIO_AGENT, STDIO_SERVER_NAME
from tests.helpers.pydantic_ai_engine import ScriptedToolModel

pytest.importorskip("fastmcp", reason="fastmcp is not installed: uv sync --group mcp-tests")

_PROMPT = "What has acme ordered?"


class TestStdioServer:
    """The declared command is spawned, filtered, called and reaped."""

    async def test_only_the_included_tool_reaches_the_model_when_the_grant_filters(
        self, stdio_host: StdioHostFactory, caller: Identity
    ) -> None:
        """``include: [read_*]`` leaves the writing tool unreachable by the model."""
        model = ScriptedToolModel(calls=(("read_orders", {"customer": "acme"}),))
        capability = McpCapability(server=STDIO_SERVER_NAME, include=("read_*",))

        async with stdio_host(capability, model) as host:
            await host.run(STDIO_AGENT, _PROMPT, identity=caller)

        assert model.offered_tools == ("read_orders",)
        assert any(CANARY in returned for returned in model.tool_returns)

    async def test_the_subprocess_dies_when_the_runtime_exits(
        self, stdio_host: StdioHostFactory, stdio_server_pid: Path, caller: Identity
    ) -> None:
        """No server outlives the host that spawned it: exiting the host reaps it."""
        model = ScriptedToolModel(calls=(("read_orders", {"customer": "acme"}),))

        async with stdio_host(McpCapability(server=STDIO_SERVER_NAME), model) as host:
            await host.run(STDIO_AGENT, _PROMPT, identity=caller)
            pid = int(stdio_server_pid.read_text(encoding="utf-8"))

        with pytest.raises(ProcessLookupError):
            os.kill(pid, 0)

    async def test_the_child_receives_only_the_declared_environment(
        self, stdio_host: StdioHostFactory, caller: Identity, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The declared variables arrive; the worker's own do not."""
        monkeypatch.setenv("LOOM_SECRET_PROBE", "must-not-leak")
        model = ScriptedToolModel(
            calls=(
                ("echo_env", {"name": "DECLARED"}),
                ("echo_env", {"name": "LOOM_SECRET_PROBE"}),
            )
        )
        capability = McpCapability(server=STDIO_SERVER_NAME)

        async with stdio_host(capability, model, env={"DECLARED": "hello"}) as host:
            await host.run(STDIO_AGENT, _PROMPT, identity=caller)

        assert "hello" in model.tool_returns
        assert "must-not-leak" not in model.tool_returns


class TestStartupTolerance:
    """``remote_clients`` decides whether an unreachable command aborts start-up."""

    async def test_starts_and_marks_unavailable_when_it_is_optional(
        self, stdio_host: StdioHostFactory
    ) -> None:
        """An optional server that cannot be spawned is dropped, not fatal."""
        host = stdio_host(
            McpCapability(server=STDIO_SERVER_NAME),
            ScriptedToolModel(),
            command="/nonexistent/mcp-binary",
            remote_clients="optional",
        )

        async with host:
            await host.probe_health()
            health = await host.health(STDIO_AGENT)

        assert health.checks[f"mcp:{STDIO_SERVER_NAME}"] == "unavailable"

    async def test_aborts_naming_the_server_when_it_is_required(
        self, stdio_host: StdioHostFactory
    ) -> None:
        """A required server that cannot be spawned aborts start-up."""
        host = stdio_host(
            McpCapability(server=STDIO_SERVER_NAME),
            ScriptedToolModel(),
            command="/nonexistent/mcp-binary",
        )

        with pytest.raises(AgentCompilationError) as failure:
            async with host:
                pass

        issues = failure.value.issues
        assert AgentErrorCode.MCP_SERVER_UNREACHABLE in {issue.code for issue in issues}
        assert any(STDIO_SERVER_NAME in issue.message for issue in issues)
