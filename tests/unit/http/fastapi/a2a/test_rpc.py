"""The JSON-RPC catalogue the A2A surface answers run errors with."""

from __future__ import annotations

from loom.ai.errors import AgentRunErrorCode
from loom.http.fastapi.a2a.rpc import RUN_ERROR_DETAILS


class TestRunErrorDetails:
    def test_every_run_error_code_has_a_detail(self) -> None:
        """The catalogue degrades silently on a gap, so a missing code ships unnoticed."""
        assert set(RUN_ERROR_DETAILS) == set(AgentRunErrorCode)
