"""Every code-keyed catalogue of ``loom.ai`` covers every code.

The catalogues document themselves as total; a gap would raise ``KeyError`` or
degrade silently in production, so CI reports it instead.
"""

from __future__ import annotations

import pytest

from loom.ai.errors import AgentRunErrorClass, AgentRunErrorCode
from loom.http.fastapi.a2a.rpc import RUN_ERROR_DETAILS


class TestRunErrorClasses:
    @pytest.mark.parametrize("code", list(AgentRunErrorCode), ids=str)
    def test_every_run_error_code_has_a_class(self, code: AgentRunErrorCode) -> None:
        """``error_class`` raises ``KeyError`` for a code it does not know."""
        assert isinstance(code.error_class, AgentRunErrorClass)


class TestRunErrorDetails:
    def test_every_a2a_detail_is_mapped(self) -> None:
        """The A2A detail catalogue degrades silently, so a gap ships unnoticed."""
        assert set(RUN_ERROR_DETAILS) == set(AgentRunErrorCode)
