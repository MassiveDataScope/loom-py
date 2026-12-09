"""The composition root hands the host its client factories (FR-025, FR-040).

``create_app`` used to build :class:`~loom.ai.execution.AgentHost` with neither
``mcp_client_factory`` nor ``a2a_client_factory``. An artifact granting either
kind therefore compiled and then aborted start-up with "no MCP client factory is
configured" — a failure no deployment could act on, because nothing in the
configuration file was wrong.

These tests drive the real ``create_app`` over a temporary project and enter its
lifespan, which is where the host opens its live clients. Both grants point
at addresses nothing serves, so start-up still fails; what must have changed is
*why*. The absence of the missing-factory wording is the assertion: it can only
be produced by a host that was handed no factory at all.

The addresses use the discard port on the loopback: nothing serves an MCP
endpoint or an agent card there, ever, so start-up fails without a single
packet leaving the machine.
"""

from __future__ import annotations

from typing import Any

import pytest

from tests.helpers.agent_entry_points import StartIssues

_SERVER = "tools"
_REMOTE = "translations"
_UNREACHABLE = "https://127.0.0.1:9"

_UNREACHABLE_PEERS: dict[str, Any] = {
    "mcp_servers": {_SERVER: {"url": f"{_UNREACHABLE}/mcp"}},
    "a2a_agents": {_REMOTE: {"url": f"{_UNREACHABLE}/{_REMOTE}"}},
    "startup_timeout_ms": 2000,
}

_MCP_GRANT: dict[str, Any] = {"kind": "mcp", "server": _SERVER}
_A2A_GRANT: dict[str, Any] = {"kind": "a2a", "agent": _REMOTE}


class TestGrantedClientFactories:
    """An ``mcp`` or ``a2a`` grant reaches a client factory, not a missing-factory refusal."""

    @pytest.mark.parametrize(
        ("capability", "missing_factory"),
        [
            pytest.param(_MCP_GRANT, "no MCP client factory is configured", id="mcp"),
            pytest.param(_A2A_GRANT, "no A2A client factory is configured", id="a2a"),
        ],
    )
    def test_does_not_complain_about_the_factory_when_the_artifact_grants_a_peer(
        self, start_issues: StartIssues, capability: dict[str, Any], missing_factory: str
    ) -> None:
        """The wording only a factory-less host produces must be gone."""
        issues = start_issues(capability, **_UNREACHABLE_PEERS)

        assert not any(missing_factory in issue.message for issue in issues)

    @pytest.mark.parametrize(
        ("capability", "peer"),
        [pytest.param(_MCP_GRANT, _SERVER, id="mcp"), pytest.param(_A2A_GRANT, _REMOTE, id="a2a")],
    )
    def test_names_the_peer_when_the_artifact_grants_it(
        self, start_issues: StartIssues, capability: dict[str, Any], peer: str
    ) -> None:
        """The operator is told which registered peer could not be reached, by its name."""
        issues = start_issues(capability, **_UNREACHABLE_PEERS)

        assert any(peer in issue.message for issue in issues)

    def test_does_not_expose_the_url_when_the_remote_agent_is_unreachable(
        self, start_issues: StartIssues
    ) -> None:
        """The address is deployment topology; the issue names the agent only (FR-038)."""
        issues = start_issues(_A2A_GRANT, **_UNREACHABLE_PEERS)

        assert all(issue.component == _REMOTE for issue in issues)
