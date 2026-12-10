"""The HTTP status of a run error is decided for every code, never by omission."""

from __future__ import annotations

from loom.ai.errors import AgentRunErrorCode
from loom.http.fastapi.agents.endpoints import RUN_ERROR_STATUS


class TestRunErrorStatus:
    def test_every_run_error_code_has_a_status(self) -> None:
        """A code added to the enum without a status fails here, not as an unhandled lookup.

        The omission it guards against let ``USAGE_LIMIT_EXCEEDED`` fall through
        to a 500 instead of the 422 every other ``LIMIT``-class code publishes.
        """
        assert set(RUN_ERROR_STATUS) == set(AgentRunErrorCode)
