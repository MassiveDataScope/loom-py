"""H5: what an adapter declares and cannot be satisfied fails at startup, naming its path.

The server and agent names are checked when the AI phase composes, before
seal; the tool filter when the host lists the server at startup. A host
without agents refuses an adapter's declaration as it refuses one in
``execute()``.
"""

from __future__ import annotations

import pytest

from loom.ai.errors import AgentCompilationError, AgentErrorCode
from loom.core.di.container import LoomContainer
from tests.helpers.call_counts import CallCounter
from tests.integration.ai.adapters.conftest import AgentlessHost, Compose
from tests.integration.ai.adapters.doubles import (
    PATH_FROM_CALLBACK,
    PATH_TO_ANALYST,
    PATH_TO_GATEWAY,
    AcmeAuditCallback,
    AcmeFakeAdvice,
    AcmeFakeQuotes,
    AcmeMarket,
    AcmeNarrowQuotes,
    AcmeTypoAdvice,
    AcmeTypoQuotes,
)


class TestUnknownNameThroughAnAdapter:
    @pytest.mark.parametrize(
        ("host", "bindings", "code", "path"),
        [
            (
                None,
                {"quotes": AcmeTypoQuotes, "advice": AcmeFakeAdvice()},
                AgentErrorCode.MCP_MARKER_UNKNOWN,
                PATH_TO_GATEWAY,
            ),
            (
                None,
                {"quotes": AcmeFakeQuotes(), "advice": AcmeTypoAdvice},
                AgentErrorCode.AGENT_MARKER_UNKNOWN,
                PATH_TO_ANALYST,
            ),
            (
                AgentlessHost((AcmeMarket,)),
                {"advice": AcmeFakeAdvice()},
                AgentErrorCode.MCP_MARKER_UNKNOWN,
                PATH_TO_GATEWAY,
            ),
            (
                AgentlessHost((AcmeMarket,)),
                {"quotes": AcmeFakeQuotes()},
                AgentErrorCode.AGENT_MARKER_UNKNOWN,
                PATH_TO_ANALYST,
            ),
        ],
        ids=["hosted-server", "hosted-agent", "agentless-server", "agentless-agent"],
    )
    def test_fails_before_seal_naming_the_path(
        self,
        compose: Compose,
        host: AgentlessHost | None,
        bindings: dict[str, object],
        code: AgentErrorCode,
        path: str,
    ) -> None:
        with (
            CallCounter(LoomContainer.seal.__code__) as seals,
            pytest.raises(AgentCompilationError) as raised,
        ):
            compose(host=host, **bindings)

        assert {issue.code for issue in raised.value.issues} == {code}
        assert path in str(raised.value)
        assert seals.receivers == []


class TestUnknownToolThroughAnAdapter:
    async def test_fails_when_the_runtime_starts_naming_the_path(self, compose: Compose) -> None:
        host = compose(quotes=AcmeNarrowQuotes, advice=AcmeFakeAdvice()).ai.agent_host
        assert host is not None

        with pytest.raises(AgentCompilationError) as raised:
            async with host:
                pass

        codes = {issue.code for issue in raised.value.issues}
        assert codes == {AgentErrorCode.USECASE_TOOL_FILTER_MATCHES_NOTHING}
        assert PATH_TO_GATEWAY in str(raised.value)


class TestHostWithoutAgents:
    def test_refuses_a_callback_reaching_an_adapter_declaration(self, compose: Compose) -> None:
        with (
            CallCounter(LoomContainer.seal.__code__) as seals,
            pytest.raises(AgentCompilationError) as raised,
        ):
            compose(host=AgentlessHost((), callbacks=(AcmeAuditCallback,)), advice=AcmeFakeAdvice())

        codes = {issue.code for issue in raised.value.issues}
        assert codes == {AgentErrorCode.MCP_MARKER_UNKNOWN}
        assert PATH_FROM_CALLBACK in str(raised.value)
        assert seals.receivers == []
