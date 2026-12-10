"""Inbound A2A transport: one JSON-RPC endpoint and one card per published agent.

Serves the A2A protocol on top of
:class:`~loom.ai.execution.AgentHost`, reusing the pure projections of
:mod:`loom.ai.a2a.card` and :mod:`loom.ai.a2a.events`. Nothing here re-derives
the card or the event mapping: this module is transport only. The body cap is
:class:`~loom.http.asgi.RequestBodyLimit`, and the rules every agent transport
shares — the caller check, the span that survives a disconnect and the heartbeat
race — come from :mod:`loom.ai.transport` rather than from the HTTP surface's
private names.

``fasta2a.schema`` supplies the wire contract and the error taxonomy; the
ready-made ``fasta2a`` application is not mounted. Every run goes through
:class:`~loom.ai.execution.AgentHost`, under the caller's ``Identity``,
``max_concurrent_runs``, ``run_timeout_ms``, the run span and the outward
redaction.

This module is composition only. The three layers it assembles each state
their own rules: :mod:`loom.http.fastapi.a2a.rpc` owns the JSON-RPC envelope and the
error taxonomy, :mod:`loom.http.fastapi.a2a.handlers` owns the methods, and
:mod:`loom.http.fastapi.a2a.binding` owns what may be published and how safely — the
start-up refusals included.
"""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import cast

from fastapi import FastAPI
from starlette.requests import Request
from starlette.responses import Response

from loom.ai.a2a.card import DEFAULT_A2A_PREFIX, AgentCard, card_path
from loom.ai.compiler import AgentPlan
from loom.ai.config import A2AConfig, AiConfig
from loom.ai.errors import AgentCompilationError, AgentErrorCode
from loom.ai.event import AiEvent, AiKey
from loom.ai.execution import AgentHost
from loom.ai.transport import BODY_OVERHEAD_BYTES, TransportError
from loom.core.identity import Identity
from loom.core.observability.observability import Observability
from loom.http.asgi import RequestBodyLimit
from loom.http.fastapi.a2a.binding import PublishedAgent
from loom.http.fastapi.a2a.handlers import A2AMethods, Call, Handler
from loom.http.fastapi.a2a.rpc import (
    RpcFault,
    decode_envelope,
    error_response,
    invalid_params_error,
    method_not_found_error,
    require_method,
    unexpected_error,
)
from loom.http.fastapi.agents.response import error_response as flat_error_response
from loom.http.fastapi.agents.response import require_caller
from loom.http.fastapi.auth.wiring import ResolvedAuth
from loom.http.json import ENCODER

_logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class A2AExposure:
    """Publish the agents named in ``ai.a2a.expose`` over A2A.

    Each published agent gets one anonymous card route and one JSON-RPC route,
    private unless the agent declares ``allow_anonymous``, serving
    ``message/send`` and ``message/stream``; every other A2A method answers a
    named JSON-RPC error, as its card says.

    Args:
        host: Entered host serving the agents.
        config: Parsed ``ai:`` section.
        plans: Compiled plans the host was built from; the card is projected
            from them, which is why they are passed explicitly instead of read
            back out of the host.
        auth: The application's authentication; its mechanism names the
            security scheme the card advertises.
        observability: Runtime emitting one span per run.
        prefix: Path prefix the A2A surface is mounted under.

    Example::

        A2AExposure(host, ai_config, plans, auth).mount_on(app)
    """

    host: AgentHost
    config: AiConfig
    plans: Sequence[AgentPlan]
    auth: ResolvedAuth
    observability: Observability = field(default_factory=Observability.noop)
    prefix: str = DEFAULT_A2A_PREFIX

    def mount_on(self, app: FastAPI) -> None:
        """Mount the card and the JSON-RPC route of every published agent.

        With no ``ai.a2a`` section nothing is mounted and nothing is logged.

        Raises:
            ConfigError: When a private agent is published while the application
                verifies no caller, or verifies JWTs without a validated ``aud``.
            AgentCompilationError: With ``STATE_SURFACE_UNSUPPORTED`` for an
                exposed agent declaring a state shape.
        """
        if self.config.a2a is None:
            return
        agents = self._published_agents()
        for agent in agents:
            if not agent.is_anonymous_allowed:
                self.auth.require_authenticator(f"Agent {agent.name!r}")
                self.auth.require_jwt_audience(f"Agent {agent.name!r}")
        handlers = A2AMethods(
            self.host, self.config, self.prefix, self.observability
        ).dispatch_table()
        for agent in agents:
            app.add_api_route(
                card_path(agent.name, prefix=self.prefix), agent.card_response, methods=["GET"]
            )
            rpc_path = f"{self.prefix}/{agent.name}"
            app.add_api_route(
                rpc_path, self._rpc_handler(agent, handlers, path=rpc_path), methods=["POST"]
            )
            agent.announce(prefix=self.prefix)

    def _published_agents(self) -> tuple[PublishedAgent, ...]:
        """Select the exposed agents that really exist, warning about the ones that do not.

        ``expose`` is authoritative and never empty (``A2A_EXPOSE_EMPTY``): an
        empty list means no agent, never all of them. A plan declaring
        ``deps_type`` or ``deps_schema`` is refused: the A2A message carries no
        state.
        """
        a2a = cast(A2AConfig, self.config.a2a)
        mechanism = self.auth.authenticator.name if self.auth.authenticator is not None else None
        plans = {plan.name: plan for plan in self.plans}
        published: list[PublishedAgent] = []
        for name in a2a.expose:
            plan = plans.get(name)
            if plan is None or not self.host.has_agent(name):
                _logger.warning(AiEvent.A2A_AGENT_NOT_COMPILED, extra={AiKey.AGENT: name})
                continue
            if plan.state is not None:
                raise AgentCompilationError(
                    [AgentErrorCode.STATE_SURFACE_UNSUPPORTED.issue(component=name, surface="a2a")]
                )
            card = AgentCard(plan, a2a, mechanism, self.prefix).document
            published.append(
                PublishedAgent(
                    name=name,
                    card=ENCODER.encode(card),
                    max_steps=plan.policies.max_iterations,
                    is_anonymous_allowed=self.config.is_anonymous_allowed(name),
                    conversational=plan.conversation is not None,
                )
            )
        return tuple(published)

    def _rpc_handler(
        self, agent: PublishedAgent, handlers: Mapping[str, Handler], *, path: str
    ) -> Callable[[Request], Awaitable[Response]]:
        """Build the JSON-RPC endpoint of one published agent.

        Authentication is the one failure answered outside the protocol: it
        precedes JSON-RPC, so an unverified caller gets a flat HTTP 401 and
        never reaches the dispatcher. Everything from the body read onwards
        answers in JSON-RPC, an oversized body included, since a prompt over
        the cap detected one layer later already answers ``-32602``.
        """
        body_limit = RequestBodyLimit(self.config.max_prompt_bytes + BODY_OVERHEAD_BYTES)

        async def dispatch(request: Request, identity: Identity) -> Response:
            request_id: int | str | None = None
            try:
                body = await body_limit.read(request)
                if body is None:
                    raise TransportError.prompt_too_large(body_limit.max_bytes)
                envelope = decode_envelope(body)
                request_id = envelope.id
                method = require_method(envelope)
                handler = handlers.get(method)
                if handler is None:
                    return error_response(request_id, method_not_found_error(method))
                return await handler(Call(agent, request_id, envelope.params, identity))
            except TransportError as exc:
                return error_response(request_id, invalid_params_error(exc.message))
            except RpcFault as exc:
                return error_response(request_id, exc.error)
            except Exception:
                _logger.exception(AiEvent.ENDPOINT_FAILED, extra={AiKey.AGENT: agent.name})
                return error_response(request_id, unexpected_error())

        async def serve_rpc(request: Request) -> Response:
            try:
                identity = await require_caller(
                    request.scope, path, is_anonymous_allowed=agent.is_anonymous_allowed
                )
            except TransportError as exc:
                return flat_error_response(
                    exc.status_code, exc.code, exc.message, headers=exc.headers
                )
            return await dispatch(request, identity)

        return serve_rpc
