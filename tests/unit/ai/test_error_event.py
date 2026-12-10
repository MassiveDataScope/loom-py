"""The terminal ``error`` event of a failure, the one both agent surfaces send.

The two surfaces used to map a failure to their terminal frame each on their
own; one matched the class exactly and lost a subclass's code.
"""

from __future__ import annotations

from loom.ai.abc import ErrorEvent
from loom.ai.errors import AgentRunErrorCode
from tests.helpers.ai import TimeoutWithContext


class TestErrorEventFromException:
    def test_keeps_the_code_when_the_failure_is_a_run_error_subclass(self) -> None:
        event = ErrorEvent.from_exception(TimeoutWithContext("sql_analytics"))

        assert event.code is AgentRunErrorCode.TOOL_TIMEOUT

    def test_degrades_to_provider_unavailable_when_the_failure_is_not_a_run_error(
        self, unexpected_failure_event: ErrorEvent
    ) -> None:
        assert unexpected_failure_event.code is AgentRunErrorCode.PROVIDER_UNAVAILABLE

    def test_leaks_no_text_when_the_failure_is_not_a_run_error(
        self, unexpected_failure_event: ErrorEvent
    ) -> None:
        assert "postgres://" not in unexpected_failure_event.message
