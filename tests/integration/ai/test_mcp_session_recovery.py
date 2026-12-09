"""A shared MCP session that died after it opened serves the next call again.

The worker opens one session per server at start-up and every run and every
``Mcp()`` marker speaks through it. When the server behind it goes away after
that -- a transport error under an in-flight call, a redeploy, a child that
exits -- the holder the host keeps open also keeps the dead client from ever
being re-entered, so every later call failed until the process was restarted.
Driven over a real stdio child, which the test can kill.
"""

from __future__ import annotations

import os
import signal
from pathlib import Path

import pytest

from loom.ai.compiler import CompiledMcpCapability
from loom.ai.engines.pydantic_ai import PydanticAIEnginePlugin

pytest.importorskip("fastmcp", reason="fastmcp is not installed: uv sync --group mcp-tests")


class TestASessionThatDiedAfterOpening:
    @staticmethod
    def _kill(pid_file: Path) -> int:
        """Kill the server whose pid *pid_file* holds and return that pid."""
        pid = int(pid_file.read_text(encoding="utf-8"))
        os.kill(pid, signal.SIGKILL)
        return pid

    async def test_the_call_after_the_failed_one_is_served_by_a_new_session(
        self, stdio_server_pid: Path, stdio_server: CompiledMcpCapability
    ) -> None:
        provider = PydanticAIEnginePlugin()

        async with provider.mcp_client_factory(stdio_server) as session:
            first = await session.call_tool("read_orders", {"customer": "acme"})
            assert first.ok

            dead = self._kill(stdio_server_pid)
            stdio_server_pid.unlink()
            with pytest.raises(Exception):  # noqa: B017, PT011 -- whatever the dead transport raises
                await session.call_tool("read_orders", {"customer": "acme"})

            again = await session.call_tool("read_orders", {"customer": "acme"})

            assert again.ok
            assert int(stdio_server_pid.read_text(encoding="utf-8")) != dead
