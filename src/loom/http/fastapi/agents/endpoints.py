"""HTTP surface of the agent host: ``/run``, ``/stream`` and ``/health``.

Mirrors :meth:`loom.http.fastapi.sql.exposure.SqlExposure.mount_on`. Mounting is a double
opt-in — an agent needs ``enabled`` **and** a named ``auth`` in ``ai.endpoints``
— every mount is announced with a WARNING carrying its security state, and an
agent that opts in without a usable authenticator aborts start-up instead of
serving anonymously by accident.

Two request-path rules:

* Authentication is evaluated **before** existence, so an anonymous probe for
  an unknown agent gets ``401`` and the surface cannot be used to enumerate the
  agents an application runs. Each route asks the lock of every private route
  first, ``/health`` included. An agent declaring ``allow_anonymous`` still
  asks the mechanism: it runs anonymous only when nothing was presented.
* The body is capped **while it is read**. The declared ``Content-Length`` is a
  fast path for honest clients, never the cap.

The caller check comes from :mod:`loom.http.fastapi.agents.transport` and the cap from
:class:`~loom.http.asgi.RequestBodyLimit`, both shared with the A2A surface:
they are properties of an agent transport, not of this wire protocol.
"""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator, Callable, Mapping
from dataclasses import dataclass, field
from functools import cached_property
from types import MappingProxyType
from typing import Annotated, Any, Final

import msgspec
from fastapi import FastAPI
from starlette.requests import Request
from starlette.responses import Response, StreamingResponse

from loom.ai.abc import (
    CONVERSATION_ID_MAX_LENGTH,
    TERMINAL_EVENTS,
    AgentEvent,
    ErrorEvent,
    HealthState,
    StateShape,
)
from loom.ai.config import AgentEndpointConfig, AiConfig
from loom.ai.errors import AgentRunError, AgentRunErrorCode
from loom.ai.event import AiEvent, AiKey
from loom.ai.execution import AgentHost
from loom.core.errors import BoundaryValidationError
from loom.core.identity import Identity
from loom.core.log_names import LogField
from loom.core.model import LoomFrozenStruct
from loom.core.observability.event import Scope
from loom.core.observability.observability import Observability
from loom.core.tracing import get_trace_id
from loom.http.asgi import RequestBodyLimit
from loom.http.errors import INTERNAL_ERROR_MESSAGE, HttpErrorMapper
from loom.http.fastapi.agents.response import AgentJSONResponse, error_response
from loom.http.fastapi.agents.streaming import encode_sse_event, stream_sse
from loom.http.fastapi.agents.transport import (
    BODY_OVERHEAD_BYTES,
    HEARTBEAT_MS,
    TransportError,
    require_caller,
)
from loom.http.fastapi.auth.wiring import ResolvedAuth

_logger = logging.getLogger(__name__)

_MEDIA_TYPE_SSE: Final[str] = "text/event-stream"

RUN_ERROR_STATUS: Final[Mapping[AgentRunErrorCode, int]] = MappingProxyType(
    {
        AgentRunErrorCode.OUTPUT_SCHEMA_VIOLATION: 422,
        AgentRunErrorCode.MAX_ITERATIONS_EXCEEDED: 422,
        AgentRunErrorCode.USAGE_LIMIT_EXCEEDED: 422,
        AgentRunErrorCode.STATE_UNDECLARED: 422,
        AgentRunErrorCode.STATE_REQUIRED: 422,
        AgentRunErrorCode.PROVIDER_UNAVAILABLE: 503,
        AgentRunErrorCode.PROVIDER_RATE_LIMITED: 503,
        AgentRunErrorCode.TOOL_UNAVAILABLE: 503,
        AgentRunErrorCode.TOOL_TIMEOUT: 504,
        AgentRunErrorCode.RUN_TIMEOUT: 504,
        AgentRunErrorCode.CONVERSATION_LOAD_TIMEOUT: 504,
        AgentRunErrorCode.TOO_MANY_RUNS: 429,
        AgentRunErrorCode.UNAUTHORIZED: 403,
        AgentRunErrorCode.HOOK_FAILED: 500,
        AgentRunErrorCode.CONVERSATION_LOAD_FAILED: 500,
        AgentRunErrorCode.CANCELLED: 500,
        AgentRunErrorCode.MCP_GRANT_UNKNOWN: 500,
        AgentRunErrorCode.MCP_SERVER_NOT_GRANTED: 500,
        AgentRunErrorCode.SQL_GRANT_UNKNOWN: 500,
        AgentRunErrorCode.TOOL_UNKNOWN: 500,
        AgentRunErrorCode.TOOL_UNTYPED: 500,
        AgentRunErrorCode.TOOL_RESULT_UNSTRUCTURED: 500,
        AgentRunErrorCode.TOOL_DECODE_FAILED: 500,
        AgentRunErrorCode.TOOL_CALL_FAILED: 500,
        AgentRunErrorCode.MCP_CALL_INTERRUPTED: 500,
        AgentRunErrorCode.AGENT_CALL_CYCLE: 500,
        AgentRunErrorCode.AGENT_CALL_TOO_DEEP: 500,
        AgentRunErrorCode.AGENT_RUN_SHAPE_WITH_HOOK: 500,
        AgentRunErrorCode.COST_NOT_MEASURABLE: 500,
    }
)
"""The HTTP status ``/run`` answers each run-error code with; every code has one.

A ``500`` is deliberate for the application's own failures (``HOOK_FAILED``,
``CONVERSATION_LOAD_FAILED``), for wiring bugs (an unknown grant or tool, a tool
call that raised, a call cycle or depth), for a client-side cancellation and for
a deployment defect (a ``max_usd`` against a model the price catalogue cannot
price). ``MCP_CALL_INTERRUPTED`` and ``COST_NOT_MEASURABLE`` are not ``503``s
even though the first is a transport failure and the second is classed
``INFRASTRUCTURE``: a ``503`` is retried by default, and neither is retriable.
"""


_ABSENT_STATE: Final[frozenset[bytes]] = frozenset({b"", b"null"})
"""Raw bytes meaning "the caller sent no ``state``": the field's own default
(an empty ``Raw``) and an explicit JSON ``null`` decode to these, and
:class:`AgentRunRequest` cannot tell them apart (see its own docstring)."""


class AgentRunRequest(LoomFrozenStruct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """Body accepted by ``/run`` and ``/stream``: a prompt, an optional thread and state.

    ``conversation_id`` is opaque to the host: it selects the conversation the
    loader use case receives, when the artifact declares one, and is copied
    verbatim into the output hook's command. Its bounds are enforced here, at decode, so an
    out-of-range value is a ``422`` and never reaches the host.

    ``state`` is ``msgspec.Raw`` rather than a decoded value: this struct is
    decoded by the one module-level :data:`_REQUEST_DECODER` shared by every
    agent, which cannot know any one artefact's declared state shape.
    ``Raw`` stops decoding at this field, so :meth:`decoded_state` can parse
    those bytes exactly once, against the artefact's own shape.

    The default is an empty ``Raw``; :meth:`decoded_state` treats it and an
    explicit JSON ``null`` alike, as "no state given".
    """

    prompt: str
    conversation_id: (
        Annotated[str, msgspec.Meta(min_length=1, max_length=CONVERSATION_ID_MAX_LENGTH)] | None
    ) = None
    state: msgspec.Raw = msgspec.field(default_factory=msgspec.Raw)

    def decoded_state(self, agent: str, state_shape: StateShape | None) -> Mapping[str, Any] | None:
        """Decode this request's ``state`` bytes exactly once, against *agent*'s declared shape.

        Args:
            agent: Agent this request targets, named in a raised error.
            state_shape: The agent's declared state shape, or ``None`` when it
                declares neither ``deps_type`` nor ``deps_schema``.

        Returns:
            ``None`` when the caller sent no state. Otherwise the normalised
            mapping the dependency bundle carries.

        Raises:
            TransportError: 422 ``STATE_NOT_DECLARED`` when a state is given
                and *state_shape* is ``None``; 422 ``INVALID_STATE`` when it
                does not fit the declared shape.
        """
        raw = bytes(self.state)
        if raw in _ABSENT_STATE:
            return None
        if state_shape is None:
            raise TransportError(
                422,
                "STATE_NOT_DECLARED",
                f"agent {agent!r} declares no state (no 'deps_type' or 'deps_schema'); "
                "remove 'state' from the request or declare a state shape on the artefact",
            )
        try:
            return state_shape.decode(raw)
        except (BoundaryValidationError, msgspec.DecodeError) as exc:
            raise TransportError(422, "INVALID_STATE", str(exc)) from exc


_REQUEST_DECODER = msgspec.json.Decoder(AgentRunRequest)


@dataclass(frozen=True)
class AgentExposure:
    """Serve ``/run``, ``/stream`` and ``/health`` for every agent opted into HTTP.

    Only agents present in ``ai.endpoints`` with ``enabled`` **and** a named
    ``auth`` are reachable; every other compiled agent exposes no HTTP
    surface at all. Each mount is announced with a WARNING carrying its
    security state.

    Args:
        host: Entered host serving the agents.
        config: Parsed ``ai:`` section.
        auth: The application's authentication.
        observability: Emits one span per run, over both ``/run`` and
            ``/stream``. This surface is the single owner of that span:
            :class:`~loom.ai.execution.AgentHost` emits none.
        prefix: Path prefix the routes are mounted under.

    Example::

        AgentExposure(host, ai_config, auth).mount_on(app)
    """

    host: AgentHost
    config: AiConfig
    auth: ResolvedAuth
    observability: Observability = field(default_factory=Observability.noop)
    prefix: str = "/agents"

    @cached_property
    def exposed(self) -> Mapping[str, AgentEndpointConfig]:
        """The agents opted into HTTP: an ``ai.endpoints`` stanza in force."""
        return MappingProxyType(
            {name: endpoint for name, endpoint in self.config.endpoints.items() if endpoint.active}
        )

    @cached_property
    def _body_limit(self) -> RequestBodyLimit:
        return RequestBodyLimit(
            self.config.max_prompt_bytes + self.config.max_state_bytes + BODY_OVERHEAD_BYTES
        )

    def mount_on(self, app: FastAPI) -> None:
        """Mount the three routes, when any agent is exposed, and announce each agent.

        Raises:
            ConfigError: When a private agent is exposed while the application
                verifies no caller, or verifies JWTs without a validated ``aud``.
        """
        if not self.exposed:
            return
        for name in self.exposed:
            if not self.config.is_anonymous_allowed(name):
                self.auth.require_verified_callers(f"Agent {name!r}")
        run_path = f"{self.prefix}/{{name}}/run"
        app.add_api_route(run_path, self._run_handler(run_path), methods=["POST"])
        stream_path = f"{self.prefix}/{{name}}/stream"
        app.add_api_route(stream_path, self._stream_handler(stream_path), methods=["POST"])
        health_path = f"{self.prefix}/{{name}}/health"
        app.add_api_route(health_path, self._health_handler(health_path), methods=["GET"])
        for name, endpoint in self.exposed.items():
            self._announce(name, endpoint)

    async def _caller(self, request: Request, name: str, path: str) -> Identity:
        """The caller of *request*: the lock, asked before the agent's existence is checked.

        A refusal propagates to the application's error handlers, so the agent
        routes answer it with the body every other locked route answers.

        Raises:
            Unauthenticated: The lock's ``401`` for a request presenting nothing.
            InvalidCredentials: The lock's ``401`` for a refused credential.
            AuthenticationUnavailable: The lock's ``503``.
        """
        return await require_caller(
            request.scope, path, is_anonymous_allowed=self.config.is_anonymous_allowed(name)
        )

    def _require_exposed(self, name: str) -> None:
        """Refuse an agent not compiled or not exposed.

        Raises:
            TransportError: ``404 AGENT_NOT_FOUND``.
        """
        if name not in self.exposed or not self.host.has_agent(name):
            raise TransportError(404, "AGENT_NOT_FOUND", f"no agent named {name!r} is exposed")

    async def _read_request(
        self, request: Request, name: str
    ) -> tuple[AgentRunRequest, Mapping[str, Any] | None]:
        """Read and validate the body of one invocation, decoding ``state`` once.

        ``max_prompt_bytes`` caps the ``prompt`` field alone and
        ``max_state_bytes`` the raw ``state`` bytes alone, measured before decode.

        Raises:
            TransportError: 413 when the body, the prompt or ``state`` exceeds
                its own cap; 422 when the body is not the documented shape, or
                ``state`` does not fit the artefact's declared shape.
        """
        body = await self._body_limit.read(request)
        if body is None:
            raise TransportError.prompt_too_large(self._body_limit.max_bytes)
        try:
            parsed = _REQUEST_DECODER.decode(body)
        except msgspec.DecodeError as exc:
            raise TransportError(422, "INVALID_REQUEST", str(exc)) from exc
        if len(parsed.prompt.encode("utf-8")) > self.config.max_prompt_bytes:
            raise TransportError.prompt_too_large(self.config.max_prompt_bytes)
        if len(bytes(parsed.state)) > self.config.max_state_bytes:
            raise TransportError(
                413,
                "STATE_TOO_LARGE",
                f"'state' exceeds the maximum accepted size ({self.config.max_state_bytes} bytes)",
            )
        return parsed, parsed.decoded_state(name, self.host.state_shape(name))

    def _run_error_response(self, error: AgentRunError) -> Response:
        """Map a run-error code onto its published HTTP status; a ``5xx`` hides the message."""
        status = RUN_ERROR_STATUS[error.code]
        if status >= 500:
            _logger.error(
                AiEvent.RUN_FAILED,
                extra={
                    AiKey.INTERACTION: error.interaction_id,
                    LogField.ERROR_CODE: error.code.value,
                },
                exc_info=error,
            )
        return error_response(
            status,
            str(error.code),
            HttpErrorMapper.public_message(status, str(error)),
            interaction_id=error.interaction_id,
        )

    def _run_handler(self, path: str) -> Callable[[Request, str], object]:
        """Build the handler serving one complete run."""

        async def run_agent(request: Request, name: str) -> Response:
            identity = await self._caller(request, name, path)
            try:
                self._require_exposed(name)
                body, state = await self._read_request(request, name)
                span = self.observability.open_span(
                    Scope.AGENT,
                    "agent_run",
                    trace_id=get_trace_id(),
                    route=path,
                    method="POST",
                    status_code=200,
                    agent=name,
                    mechanism=identity.mechanism,
                )
                with span.end_on_exit(), span.as_current():
                    result = await self.host.projected_run(
                        span,
                        name,
                        body.prompt,
                        identity=identity,
                        conversation_id=body.conversation_id,
                        state=state,
                    )
                return AgentJSONResponse(content=result.wire_payload)
            except TransportError as exc:
                return error_response(exc.status_code, exc.code, exc.message)
            except AgentRunError as exc:
                return self._run_error_response(exc)
            except Exception:
                _logger.exception(AiEvent.ENDPOINT_FAILED, extra={AiKey.AGENT: name})
                return error_response(500, "INTERNAL_ERROR", INTERNAL_ERROR_MESSAGE)

        return run_agent

    def _stream_handler(self, path: str) -> Callable[[Request, str], object]:
        """Build the handler serving one run as server-sent events."""

        async def stream_agent(request: Request, name: str) -> Response:
            identity = await self._caller(request, name, path)
            try:
                self._require_exposed(name)
                body, state = await self._read_request(request, name)
            except TransportError as exc:
                return error_response(exc.status_code, exc.code, exc.message)
            return StreamingResponse(
                self._frames(name, body, identity, state, path=path), media_type=_MEDIA_TYPE_SSE
            )

        return stream_agent

    async def _frames(
        self,
        name: str,
        body: AgentRunRequest,
        identity: Identity,
        state: Mapping[str, Any] | None,
        *,
        path: str,
    ) -> AsyncIterator[bytes]:
        """Drive one run inside the response's own task and encode it as SSE.

        The run's single span is opened here, not around the handler: the
        handler returns as soon as the response exists, while the run lasts
        for as long as the frames are pulled. The span opens on the first
        frame and closes on generator exit, the cancellation of a
        disconnected client included.

        The span carries no ``status_code``: the status line of a stream is
        committed to 200 before the run produces anything, so the field would
        read as "the run succeeded" even when the terminal frame is an
        ``error`` one or the client left mid-run.

        A stream reports its usage in its terminal event, so the span is
        annotated while the event is still typed, on the same closing
        attributes the non-streaming run publishes.
        """
        span = self.observability.open_span(
            Scope.AGENT,
            "agent_run",
            trace_id=get_trace_id(),
            route=path,
            method="POST",
            agent=name,
            mechanism=identity.mechanism,
        )

        async def annotated(events: AsyncIterator[AgentEvent]) -> AsyncIterator[AgentEvent]:
            async for event in events:
                if isinstance(event, TERMINAL_EVENTS) and event.usage is not None:
                    event.usage.annotate(span)
                yield event

        with span.end_on_exit():
            try:
                async with self.host.run_stream(
                    name,
                    body.prompt,
                    identity=identity,
                    conversation_id=body.conversation_id,
                    state=state,
                ) as events:
                    projected = self.host.projected_events(name, events)
                    async for frame in stream_sse(annotated(projected), heartbeat_ms=HEARTBEAT_MS):
                        yield frame
            except AgentRunError as exc:
                if exc.usage is not None:
                    exc.usage.annotate(span)
                yield encode_sse_event(ErrorEvent.from_exception(exc))

    def _health_handler(self, path: str) -> Callable[[Request, str], object]:
        """Build the handler serving the cached health of one agent.

        Its checks are shown to a verified caller only.
        """

        async def agent_health(request: Request, name: str) -> Response:
            identity = await self._caller(request, name, path)
            try:
                self._require_exposed(name)
            except TransportError as exc:
                return error_response(exc.status_code, exc.code, exc.message)
            health = await self.host.health(name)
            payload: dict[str, object] = {"status": health.status}
            if health.detail is not None:
                payload["detail"] = health.detail
            if identity.is_authenticated:
                payload["checks"] = dict(health.checks)
            status_code = 503 if health.status == HealthState.UNAVAILABLE else 200
            return AgentJSONResponse(content=payload, status_code=status_code)

        return agent_health

    def _announce(self, name: str, endpoint: AgentEndpointConfig) -> None:
        """Emit the startup WARNING carrying the security state of one mount."""
        if not self.host.has_agent(name):
            _logger.warning(AiEvent.ENDPOINT_AGENT_NOT_COMPILED, extra={AiKey.AGENT: name})
            return
        _logger.warning(
            AiEvent.ENDPOINT_MOUNTED,
            extra={
                AiKey.AGENT: name,
                LogField.HTTP_ROUTE: f"{self.prefix}/{name}",
                AiKey.ANONYMOUS: endpoint.allow_anonymous,
                AiKey.CONVERSATIONAL: self.host.has_conversation(name),
            },
        )
