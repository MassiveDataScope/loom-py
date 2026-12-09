"""The health probe fails open (:meth:`AgentHost.probe_health`).

``AgentEngine.health`` is a public protocol a third party implements, so it may
raise anything. Before this the probe had no guard: the first failure ended the
task for good, and ``/health`` went on answering the last cached ``ok`` forever
over a runtime whose probe was dead. The probe must instead record the failing
agent as ``unavailable`` and keep going.
"""

from __future__ import annotations

import pytest

from loom.core.errors import InvalidUse
from tests.helpers.agent_apps import EngineHostFactory
from tests.helpers.ai import ScriptedEngine

_FAILING = "brittle"
_HEALTHY = "sturdy"
_EVERY_ROUND = 1_000


class TestFailureResistantProbe:
    """One agent's failing probe must not silence the whole runtime."""

    async def test_marks_the_agent_unavailable_without_its_failure_text(
        self, engine_host: EngineHostFactory
    ) -> None:
        """A raising ``health`` is recorded as a state carrying none of the provider's text."""
        engines = {_FAILING: ScriptedEngine(health_failures=_EVERY_ROUND)}

        async with engine_host(engines) as host:
            await host.probe_health()
            health = await host.health(_FAILING)

        assert (health.status, health.detail) == (
            "unavailable",
            "the health probe failed; the detail is recorded server-side",
        )

    async def test_keeps_probing_the_rest_when_one_probe_fails(
        self, engine_host: EngineHostFactory
    ) -> None:
        """The round moves on to the next agent instead of ending."""
        engines = {
            _FAILING: ScriptedEngine(health_failures=_EVERY_ROUND),
            _HEALTHY: ScriptedEngine(),
        }

        async with engine_host(engines) as host:
            await host.probe_health()
            health = await host.health(_HEALTHY)

        assert health.status == "ok"

    async def test_recovers_when_the_probe_answers_again(
        self, engine_host: EngineHostFactory
    ) -> None:
        """The round after the failure reports ``ok``."""
        engines = {_FAILING: ScriptedEngine(health_failures=1)}

        async with engine_host(engines) as host:
            await host.probe_health()
            await host.probe_health()
            health = await host.health(_FAILING)

        assert health.status == "ok"

    async def test_refuses_a_round_on_a_host_that_was_not_entered(
        self, engine_host: EngineHostFactory
    ) -> None:
        """A round needs the engines that entering builds."""
        host = engine_host({_HEALTHY: ScriptedEngine()})

        with pytest.raises(InvalidUse, match="must be entered before use"):
            await host.probe_health()


class TestBackgroundProbe:
    """The host runs a round every ``health_cache_ttl_ms`` without being asked."""

    async def test_reports_ok_on_its_own_after_a_failed_round(
        self, engine_host: EngineHostFactory
    ) -> None:
        """The third probe starts only once a failed round and a recovered one were recorded."""
        engine = ScriptedEngine(health_failures=1)

        async with engine_host({_FAILING: engine}) as host:
            await engine.probed(times=3)
            health = await host.health(_FAILING)

        assert health.status == "ok"
