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
from loom.ai.declarative import McpCapability
from loom.ai.execution import AgentHost
from loom.core.observability.observability import Observability
from loom.http.auth.abc import Authenticator
from loom.http.fastapi.a2a.server import mount_a2a_endpoints
from loom.http.fastapi.agents.endpoints import mount_agent_endpoints
from tests.helpers.agents import ScriptedToolModel, StubClients

AGENTS_PREFIX = "/agents"
"""Prefix the HTTP agent surface is mounted under."""

A2A_PREFIX = "/a2a"
"""Prefix the A2A surface is mounted under."""

A2A_BASE_URL = "https://api.example.com"
"""Public base URL the A2A card advertises."""

SERVED_BASE_URL = "http://agents.test"
"""Base URL of the in-process client of every served app."""


@dataclass(frozen=True, slots=True)
class A2AMessage:
    """One JSON-RPC request to an A2A agent, carrying a single text part.

    ``context_id`` and ``task_id`` travel on the message only when given, so a
    test can send an empty string, a wrong type or nothing at all.
    """

    method: str
    prompt: str = "hello"
    request_id: int | str = 7
    context_id: str | int | None = None
    task_id: str | int | None = None

    def body(self) -> dict[str, Any]:
        """The JSON-RPC envelope as the client puts it on the wire."""
        message: dict[str, Any] = {
            "role": "user",
            "kind": "message",
            "messageId": "m-1",
            "parts": [{"kind": "text", "text": self.prompt}],
        }
        ids = {"contextId": self.context_id, "taskId": self.task_id}
        message.update({key: value for key, value in ids.items() if value is not None})
        return {
            "jsonrpc": "2.0",
            "id": self.request_id,
            "method": self.method,
            "params": {"message": message},
        }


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
    """An app serving an entered host, the in-process client that calls it, and the host."""

    app: FastAPI
    client: httpx.AsyncClient
    host: AgentHost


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
        mcp_clients: StubClients | None = ...,
        a2a_clients: StubClients | None = ...,
    ) -> AgentHost:
        """Return a host running *plans* with *engines*; unnamed agents get a default script.

        ``None`` for *mcp_clients* or *a2a_clients* leaves that client factory out.
        """
        ...


class RemoteHostFactory(Protocol):
    """Builds one host, not entered, over one plan and local stub remote clients only."""

    def __call__(
        self,
        plan: AgentPlan,
        *,
        mcp_clients: StubClients | None = ...,
        a2a_clients: StubClients | None = ...,
        remote_clients: str = ...,
        startup_timeout_ms: int = ...,
    ) -> AgentHost:
        """Return a host registering one MCP server per entry of *mcp_clients*.

        ``None`` for *mcp_clients* or *a2a_clients* leaves that client factory out.
        """
        ...


class StdioHostFactory(Protocol):
    """Builds one host, not entered, as the composition root does, over the stdio MCP server."""

    def __call__(
        self,
        capability: McpCapability,
        model: ScriptedToolModel,
        *,
        command: str = ...,
        env: Mapping[str, str] | None = ...,
        remote_clients: str = ...,
    ) -> AgentHost:
        """Return a host running :data:`STDIO_AGENT` with *capability*, answered by *model*.

        *command* replaces the interpreter that runs the server; *env* is the
        server's declared environment, ``None`` declaring none.
        """
        ...


class EngineHostFactory(Protocol):
    """Builds one host, not entered, serving each engine as the agent of its name."""

    def __call__(self, engines: Mapping[str, AgentEngine]) -> AgentHost:
        """Return a host with one scripted plan per entry of *engines*."""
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
