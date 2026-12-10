"""Mounting policy of the A2A surface: what is published, and how safely.

Selection and the start-up refusals: an agent no caller could authenticate
against is refused. The card paths are public; every invocation route locks
itself unless its agent allows anonymous callers.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from dataclasses import dataclass

from loom.ai.a2a.card import build_agent_card
from loom.ai.compiler import AgentPlan
from loom.ai.config import AiConfig
from loom.ai.errors import AgentCompilationError, AgentErrorCode
from loom.ai.event import AiEvent, AiKey
from loom.ai.execution import AgentHost
from loom.core.config.errors import ConfigError
from loom.core.log_names import LogField
from loom.http.auth.abc import Authenticator
from loom.http.json import ENCODER

_logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class PublishedAgent:
    """One agent published over A2A, with everything the routes need precomputed."""

    name: str
    card: bytes
    max_steps: int
    is_anonymous_allowed: bool
    conversational: bool


def published_agents(
    *,
    config: AiConfig,
    plans: Mapping[str, AgentPlan],
    host: AgentHost,
    mechanism: str | None,
    prefix: str,
) -> tuple[PublishedAgent, ...]:
    """Select the exposed agents that really exist, warning about the ones that do not.

    ``expose`` is authoritative and never empty (``A2A_EXPOSE_EMPTY``): an empty
    list means no agent, never all of them.

    A plan declaring ``deps_type`` or ``deps_schema`` is refused: the A2A
    message carries no state.

    Raises:
        AgentCompilationError: With ``STATE_SURFACE_UNSUPPORTED``, naming the
            first stateful agent found in ``expose`` and the ``a2a`` surface
            it conflicts with.
    """
    a2a = config.a2a
    assert a2a is not None  # noqa: S101
    published: list[PublishedAgent] = []
    for name in a2a.expose:
        plan = plans.get(name)
        if plan is None or not host.has_agent(name):
            _logger.warning(AiEvent.A2A_AGENT_NOT_COMPILED, extra={AiKey.AGENT: name})
            continue
        if plan.state is not None:
            raise AgentCompilationError(
                [AgentErrorCode.STATE_SURFACE_UNSUPPORTED.issue(component=name, surface="a2a")]
            )
        card = ENCODER.encode(build_agent_card(plan, a2a, mechanism=mechanism, prefix=prefix))
        published.append(
            PublishedAgent(
                name=name,
                card=card,
                max_steps=plan.policies.max_iterations,
                is_anonymous_allowed=config.is_anonymous_allowed(name),
                conversational=plan.conversation is not None,
            )
        )
    return tuple(published)


def require_usable_authenticator(
    agent: PublishedAgent, authenticator: Authenticator | None
) -> None:
    """Refuse to publish an agent whose invocation route could never be used.

    Mirrors :func:`loom.http.fastapi.agents.endpoints._require_usable_authenticator`:
    without an authenticator every invocation answers 401 forever, which is a
    dead route advertised by a live card, not a security posture.

    Raises:
        ConfigError: When no authenticator can verify callers and the agent
            declares no explicit ``allow_anonymous`` opt-out.
    """
    if authenticator is not None or agent.is_anonymous_allowed:
        return
    raise ConfigError(
        f"Agent {agent.name!r} is published in 'ai.a2a.expose' but the application configures "
        "no authentication, so every A2A invocation would be refused. Add the "
        "'app.rest.auth.jwt' section, pass create_app(authenticator=...), or opt into "
        f"anonymous callers with 'ai.endpoints.{agent.name}' enabled, its 'auth' named and "
        "'allow_anonymous: true'."
    )


def announce_publication(agent: PublishedAgent, *, prefix: str) -> None:
    """Emit the startup WARNING naming the route now reachable from outside.

    Its fields tell how callers are admitted: with a verified identity or anonymously;
    anonymous and conversational together make the ``contextId`` the only credential
    of a thread.
    """
    _logger.warning(
        AiEvent.A2A_AGENT_PUBLISHED,
        extra={
            AiKey.AGENT: agent.name,
            LogField.HTTP_ROUTE: f"{prefix}/{agent.name}",
            AiKey.ANONYMOUS: agent.is_anonymous_allowed,
            AiKey.CONVERSATIONAL: agent.conversational,
        },
    )
