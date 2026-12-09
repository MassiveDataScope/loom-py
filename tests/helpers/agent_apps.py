"""Serving pieces of the agent HTTP and A2A tests: names, surfaces and the served application.

The ``agent_app`` and ``agent_host`` fixtures in ``tests/integration/conftest.py``
build what this module types. A folder changes the surface, the middleware or
the authenticator of every app it serves by overriding ``agent_surfaces``,
``agent_middleware`` or ``agent_authenticator``; one test changes them through
the factory's keywords.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from typing import Any, Protocol, TypedDict, Unpack

import httpx
from fastapi import FastAPI
from starlette.middleware import Middleware

from loom.ai.abc import AgentEngine, DepsFactory
from loom.ai.compiler import AgentPlan
from loom.ai.config import A2AConfig, AgentEndpointConfig, AiConfig, McpServerConfig
from loom.ai.execution import AgentHost
from loom.core.identity import Identity, reset_identity, set_identity
from loom.core.observability.observability import Observability
from loom.http.auth.abc import Authenticator, RequestCredentials
from loom.http.fastapi.a2a.server import mount_a2a_endpoints
from loom.http.fastapi.agents.endpoints import mount_agent_endpoints

AGENT = "analyst"
"""Name of the agent every served app exposes unless a test names others."""

AGENTS_PREFIX = "/agents"
"""Prefix the HTTP agent surface is mounted under."""

A2A_PREFIX = "/a2a"
"""Prefix the A2A surface is mounted under."""

A2A_BASE_URL = "https://api.example.com"
"""Public base URL the A2A card advertises."""

MCP_SERVER = "tools"
"""The one MCP server the default configuration declares."""

BEARER_TOKEN = "let-me-in"
"""The one bearer token :class:`HeaderAuthenticator` accepts."""

SERVED_BASE_URL = "http://agents.test"
"""Base URL of the in-process client of every served app."""


class StubAuthenticator:
    """Authentication mechanism standing in for any configured one."""

    name = "stub"
    provides_roles = True

    async def authenticate(self, credentials: object) -> Identity | None:
        """Authenticate every caller as the same fixed subject."""
        del credentials
        return Identity(subject="stub-user", mechanism=self.name)


class HeaderAuthenticator:
    """Authenticator accepting exactly one bearer token, refusing everything else."""

    name = "jwt"
    provides_roles = True

    async def authenticate(self, credentials: RequestCredentials) -> Identity | None:
        """Return the fixed caller when the expected bearer token is present."""
        if credentials.header("authorization") != f"Bearer {BEARER_TOKEN}":
            return None
        return Identity(subject="stub-user", roles=("analyst",), mechanism=self.name)


class IdentityMiddleware:
    """Publishes a fixed identity for the duration of one request."""

    def __init__(self, app: Any, *, identity: Identity) -> None:
        self._app = app
        self._identity = identity

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        """Set the identity around the downstream ASGI call."""
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return
        token = set_identity(self._identity)
        try:
            await self._app(scope, receive, send)
        finally:
            reset_identity(token)


@dataclass(frozen=True, slots=True)
class AgentDeployment:
    """What every mounted surface serves: one entered host and how it is configured."""

    host: AgentHost
    config: AiConfig
    plans: Sequence[AgentPlan]
    authenticator: Authenticator | None
    observability: Observability


@dataclass(frozen=True, slots=True)
class AgentsSurface:
    """The HTTP agent surface: ``/run``, ``/stream`` and ``/health`` of every opted-in agent."""

    def mount(self, app: FastAPI, deployment: AgentDeployment) -> None:
        """Mount the surface on *app* under :data:`AGENTS_PREFIX`."""
        mount_agent_endpoints(
            app,
            host=deployment.host,
            config=deployment.config,
            authenticator=deployment.authenticator,
            observability=deployment.observability,
            prefix=AGENTS_PREFIX,
        )


@dataclass(frozen=True, slots=True)
class A2ASurface:
    """The inbound A2A surface: the card and the JSON-RPC endpoint of every exposed agent.

    Attributes:
        exclusions: The exclusions the caller repeats in ``exclude_paths``;
            the ones the middleware really mounts belong to the middleware.
        agents_prefix: Prefix the deployment mounts the HTTP agent surface under.
    """

    exclusions: tuple[str, ...] = ()
    agents_prefix: str = AGENTS_PREFIX

    def mount(self, app: FastAPI, deployment: AgentDeployment) -> None:
        """Mount the surface on *app* under :data:`A2A_PREFIX`."""
        mount_a2a_endpoints(
            app,
            host=deployment.host,
            config=deployment.config,
            plans=deployment.plans,
            authenticator=deployment.authenticator,
            exclude_paths=self.exclusions,
            observability=deployment.observability,
            prefix=A2A_PREFIX,
            agents_prefix=self.agents_prefix,
        )


AgentSurface = AgentsSurface | A2ASurface
"""A surface an app serves its agents over."""


@dataclass(frozen=True, slots=True)
class ServedAgents:
    """An app serving an entered host, and the in-process client that calls it."""

    app: FastAPI
    client: httpx.AsyncClient


class AgentConfigFields(TypedDict, total=False):
    """The ``ai:`` settings a test changes; every other one keeps its test-sized default."""

    endpoints: Mapping[str, AgentEndpointConfig]
    mcp_servers: Mapping[str, McpServerConfig]
    a2a: A2AConfig
    max_prompt_bytes: int
    max_state_bytes: int
    health_cache_ttl_ms: int
    max_concurrent_runs: int


class AgentConfigFactory(Protocol):
    """Builds the ``ai:`` configuration of one served host."""

    def __call__(self, **fields: Unpack[AgentConfigFields]) -> AiConfig:
        """Return the folder's default configuration with *fields* replaced."""
        ...


class AgentHostFactory(Protocol):
    """Builds one host, not entered, over scripted engines."""

    def __call__(
        self,
        *,
        config: AiConfig,
        plans: Sequence[AgentPlan] = ...,
        engines: Mapping[str, AgentEngine] = ...,
        deps: DepsFactory = ...,
    ) -> AgentHost:
        """Return a host running *plans* with *engines*; unnamed agents get a default script."""
        ...


class AgentAppFactory(Protocol):
    """Serves one host over the chosen surfaces for the duration of a ``with`` block."""

    def __call__(
        self,
        *,
        plans: Sequence[AgentPlan] = ...,
        engines: Mapping[str, AgentEngine] = ...,
        deps: DepsFactory = ...,
        surfaces: Sequence[AgentSurface] = ...,
        middleware: Sequence[Middleware] = ...,
        authenticator: Authenticator | None = ...,
        observability: Observability = ...,
        **config: Unpack[AgentConfigFields],
    ) -> AbstractAsyncContextManager[ServedAgents]:
        """Enter the host, mount the surfaces and yield the app with its client."""
        ...


class AuthenticationExcluding(Protocol):
    """Builds the authentication middleware a deployment mounts, with its exclusions."""

    def __call__(self, *excluded: str) -> Sequence[Middleware]:
        """Return the middleware refusing every request but those under *excluded*."""
        ...
