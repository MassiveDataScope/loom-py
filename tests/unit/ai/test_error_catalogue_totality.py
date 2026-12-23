"""The failure class of every run-error code is decided.

``error_class`` documents itself as total; a gap would raise ``KeyError`` in
production, so CI reports it instead.
"""

from __future__ import annotations

import pytest

from loom.ai.errors import AgentRunErrorClass, AgentRunErrorCode


class TestRunErrorClasses:
    @pytest.mark.parametrize("code", list(AgentRunErrorCode), ids=str)
    def test_every_run_error_code_has_a_class(self, code: AgentRunErrorCode) -> None:
        """``error_class`` raises ``KeyError`` for a code it does not know."""
        assert isinstance(code.error_class, AgentRunErrorClass)


class TestRunErrorDetails:
    @pytest.mark.parametrize("code", list(AgentRunErrorCode), ids=str)
    def test_every_run_error_code_has_a_public_detail(self, code: AgentRunErrorCode) -> None:
        assert code.public_detail
