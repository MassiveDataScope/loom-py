"""Pure projection of a compiled agent into its public A2A agent card.

The card is derived from the compiled :class:`~loom.ai.compiler.AgentPlan`
alone, with no A2A SDK and no web framework on the import path.

The card says *what* the agent does and never *how it is built*: instructions,
model binding, execution policies, free-form metadata and every compiled
capability handle stay inside the process.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Final

from loom.ai.compiler import AgentPlan
from loom.ai.config import A2AConfig

PROTOCOL_VERSION: Final[str] = "1.0.0"
"""A2A protocol version this projection implements."""

DEFAULT_A2A_PREFIX: Final[str] = "/a2a"
"""Path prefix the A2A surface is mounted under unless a deployment overrides it."""

SKILL_TAGS: Final[tuple[str, ...]] = ("agent",)
"""Fixed tags of the published skill.

Constant on purpose: ``plan.metadata`` carries owner, cost centre and ticket
references, so deriving tags from it would leak internals into the card.
"""

_INPUT_MODES: Final[tuple[str, ...]] = ("text/plain",)
_OUTPUT_MODES: Final[tuple[str, ...]] = ("application/json",)

_TRANSPORT_CAPABILITIES: Final[Mapping[str, bool]] = {
    "streaming": True,
    "pushNotifications": False,
    "stateTransitionHistory": False,
}

_SECURITY_SCHEMES: Final[Mapping[str, Mapping[str, Mapping[str, str]]]] = {
    "jwt": {"bearer": {"type": "http", "scheme": "bearer", "bearerFormat": "JWT"}},
    "api-key": {"apiKey": {"type": "apiKey", "in": "header", "name": "X-API-Key"}},
    "mtls": {"mutualTLS": {"type": "mutualTLS"}},
}


def _security_schemes(mechanism: str | None) -> Mapping[str, Mapping[str, str]]:
    if mechanism is None:
        return {}
    return dict(_SECURITY_SCHEMES.get(mechanism, {}))


def agent_url(base_url: str, name: str, *, prefix: str = DEFAULT_A2A_PREFIX) -> str:
    """Build the public endpoint of one agent.

    Args:
        base_url: Public base URL of the deployment; a trailing slash is a typo
            and is ignored rather than producing a different endpoint.
        name: Agent name.
        prefix: Path prefix the A2A surface is mounted under.

    Returns:
        The absolute URL clients send A2A requests to.

    Example::

        agent_url("https://api.example.com", "market")  # .../a2a/market
    """
    return f"{base_url.rstrip('/')}{prefix}/{name}"


def card_path(name: str, *, prefix: str = DEFAULT_A2A_PREFIX) -> str:
    """Build the well-known path serving one agent's card.

    The path is per agent and answers without credentials; the invocation
    surface beside it locks itself.

    Args:
        name: Agent name.
        prefix: Path prefix the A2A surface is mounted under.

    Returns:
        The path of the agent card, relative to the deployment root.
    """
    return f"{prefix}/{name}/.well-known/agent-card.json"


@dataclass(frozen=True, slots=True)
class AgentCard:
    """The public A2A agent card of one compiled agent.

    Only the agent's identity, its endpoint, the modes actually served and the
    security scheme in use are published. Instructions, model binding, region,
    credentials, policies, metadata and capability wiring are never projected.

    Args:
        plan: Compiled agent to describe.
        config: A2A exposure settings supplying the deployment's base URL.
        mechanism: Authentication mechanism the endpoint enforces; ``None``, or
            one with no A2A representation, publishes no security scheme.
        prefix: Path prefix the A2A surface is mounted under.

    Example::

        document = AgentCard(plan, config, mechanism="jwt").document
    """

    plan: AgentPlan
    config: A2AConfig
    mechanism: str | None
    prefix: str = DEFAULT_A2A_PREFIX

    @property
    def document(self) -> Mapping[str, object]:
        """The card, ready to be serialised as JSON."""
        plan = self.plan
        return {
            "protocolVersion": PROTOCOL_VERSION,
            "name": plan.name,
            "description": plan.description,
            "url": agent_url(self.config.base_url.reveal(), plan.name, prefix=self.prefix),
            "version": str(plan.spec_version),
            "capabilities": dict(_TRANSPORT_CAPABILITIES),
            "defaultInputModes": list(_INPUT_MODES),
            "defaultOutputModes": list(_OUTPUT_MODES),
            "skills": [
                {
                    "id": plan.name,
                    "name": plan.name,
                    "description": plan.description,
                    "tags": list(SKILL_TAGS),
                }
            ],
            "securitySchemes": _security_schemes(self.mechanism),
        }
