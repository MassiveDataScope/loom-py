"""The HTTP status ``/run`` answers each run error with, decided for every code."""

from __future__ import annotations

from types import MappingProxyType

from loom.ai.errors import AgentRunErrorCode
from loom.http.fastapi._agents.endpoints import RUN_ERROR_STATUS

_PUBLISHED_STATUS = MappingProxyType(
    {
        AgentRunErrorCode.OUTPUT_SCHEMA_VIOLATION: 422,
        AgentRunErrorCode.MAX_ITERATIONS_EXCEEDED: 422,
        AgentRunErrorCode.USAGE_LIMIT_EXCEEDED: 422,
        AgentRunErrorCode.STATE_UNDECLARED: 422,
        AgentRunErrorCode.STATE_REQUIRED: 422,
        AgentRunErrorCode.PROVIDER_UNAVAILABLE: 503,
        AgentRunErrorCode.PROVIDER_RATE_LIMITED: 503,
        AgentRunErrorCode.TOOL_UNAVAILABLE: 503,
        AgentRunErrorCode.TOOL_TIMEOUT: 504,
        AgentRunErrorCode.RUN_TIMEOUT: 504,
        AgentRunErrorCode.CONVERSATION_LOAD_TIMEOUT: 504,
        AgentRunErrorCode.TOO_MANY_RUNS: 429,
        AgentRunErrorCode.UNAUTHORIZED: 403,
        AgentRunErrorCode.HOOK_FAILED: 500,
        AgentRunErrorCode.CONVERSATION_LOAD_FAILED: 500,
        AgentRunErrorCode.CANCELLED: 500,
        AgentRunErrorCode.MCP_GRANT_UNKNOWN: 500,
        AgentRunErrorCode.MCP_SERVER_NOT_GRANTED: 500,
        AgentRunErrorCode.SQL_GRANT_UNKNOWN: 500,
        AgentRunErrorCode.TOOL_UNKNOWN: 500,
        AgentRunErrorCode.TOOL_UNTYPED: 500,
        AgentRunErrorCode.TOOL_RESULT_UNSTRUCTURED: 500,
        AgentRunErrorCode.TOOL_DECODE_FAILED: 500,
        AgentRunErrorCode.TOOL_CALL_FAILED: 500,
        AgentRunErrorCode.MCP_CALL_INTERRUPTED: 500,
        AgentRunErrorCode.AGENT_CALL_CYCLE: 500,
        AgentRunErrorCode.AGENT_CALL_TOO_DEEP: 500,
        AgentRunErrorCode.AGENT_RUN_SHAPE_WITH_HOOK: 500,
        AgentRunErrorCode.COST_NOT_MEASURABLE: 500,
    }
)
"""The published table: the statuses base e0c5dc81 answered, the 500 default made explicit."""


class TestRunErrorStatus:
    def test_every_run_error_code_has_a_status(self) -> None:
        """A code added to the enum without a status fails here, not as an unhandled lookup."""
        assert set(RUN_ERROR_STATUS) == set(AgentRunErrorCode)

    def test_answers_the_published_status_for_every_code(self) -> None:
        """A status that moves, a deliberate 500 turned 503 say, is a contract change."""
        assert RUN_ERROR_STATUS == _PUBLISHED_STATUS
