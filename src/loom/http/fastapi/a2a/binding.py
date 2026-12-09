"""Mounting policy of the A2A surface: what is published, and how safely.

Selection and the start-up refusals. Binding refuses to start when an
authentication exclusion covers a path under the A2A or the agents prefix other
than a card path. An agent no caller could authenticate against is refused.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Final

from loom.ai.a2a.card import build_agent_card
from loom.ai.compiler import AgentPlan
from loom.ai.config import AgentEndpointConfig, AiConfig
from loom.ai.errors import AgentCompilationError, AgentErrorCode
from loom.ai.event import AiEvent, AiKey
from loom.ai.execution import AgentHost
from loom.core.config.errors import ConfigError
from loom.core.log_names import LogField
from loom.http.auth.abc import Authenticator
from loom.http.json import ENCODER

_logger = logging.getLogger(__name__)

DEFAULT_AGENTS_PREFIX: Final[str] = "/agents"


@dataclass(frozen=True, slots=True)
class PublishedAgent:
    """One agent published over A2A, with everything the routes need precomputed."""

    name: str
    card: bytes
    max_steps: int
    endpoint: AgentEndpointConfig | None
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
                endpoint=config.active_endpoint(name),
                conversational=plan.conversation is not None,
            )
        )
    return tuple(published)


def _allows_anonymous(agent: PublishedAgent) -> bool:
    """Report whether this agent accepts an unverified external caller."""
    return agent.endpoint is not None and agent.endpoint.allow_anonymous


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
    if authenticator is not None or _allows_anonymous(agent):
        return
    raise ConfigError(
        f"Agent {agent.name!r} is published in 'ai.a2a.expose' but the application configures "
        "no authentication, so every A2A invocation would be refused. Add the "
        "'app.rest.auth.jwt' section, pass create_app(authenticator=...), or opt into "
        f"anonymous callers with 'ai.endpoints.{agent.name}' enabled, its 'auth' named and "
        "'allow_anonymous: true'."
    )


def verify_exclusions(
    exclude_paths: Sequence[str], card_paths: frozenset[str], *, prefix: str, agents_prefix: str
) -> None:
    """Refuse to start when an exclusion opens an invocation path.

    Exclusions are matched as exact strings by
    :class:`~loom.http.auth.middleware.AuthenticationMiddleware`, so a
    hand-written ``/a2a`` would not merely be useless — combined with a router
    that serves ``/a2a`` itself it opens the whole invocation surface.

    Raises:
        AgentCompilationError: With ``AUTH_EXCLUSION_OVERLAPS_AGENTS``, naming
            every offending exclusion at once.
    """
    guarded = (prefix, agents_prefix)
    offending = [
        path
        for path in dict.fromkeys(exclude_paths)
        if path not in card_paths
        and any(path == root or path.startswith(f"{root}/") for root in guarded)
    ]
    if offending:
        raise AgentCompilationError(
            [AgentErrorCode.AUTH_EXCLUSION_OVERLAPS_AGENTS.issue(paths=offending)]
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
            AiKey.ANONYMOUS: _allows_anonymous(agent),
            AiKey.CONVERSATIONAL: agent.conversational,
        },
    )
