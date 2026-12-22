"""Serve A2A runs as a terminal task or a stream of projected events."""

from __future__ import annotations

import logging
from collections.abc import AsyncGenerator, Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Final
from uuid import uuid4

import msgspec
from a2a.compat.v0_3.types import Message, MessageSendParams, TextPart
from pydantic import ValidationError
from starlette.responses import Response

from loom.ai.a2a.events import A2ARunProjection
from loom.ai.abc import CONVERSATION_ID_MAX_LENGTH, ErrorEvent
from loom.ai.config import AiConfig
from loom.ai.errors import AgentRunError
from loom.ai.event import AiEvent, AiKey
from loom.ai.execution import AgentHost
from loom.core.identity import Identity
from loom.core.log_names import LogField
from loom.core.observability.event import Scope
from loom.core.observability.observability import Observability
from loom.core.tracing import get_trace_id
from loom.http._json import ENCODER
from loom.http.fastapi._a2a.binding import PublishedAgent
from loom.http.fastapi._a2a.rpc import RpcEnvelope, RpcFault
from loom.http.fastapi._agents.response import AgentJSONResponse
from loom.http.fastapi._sse import EventStreamResponse

_logger = logging.getLogger(__name__)

_DATA_PREFIX: Final[bytes] = b"data: "
_FRAME_SUFFIX: Final[bytes] = b"\n\n"


class A2AMethodName(StrEnum):
    """The JSON-RPC method names of A2A 0.3."""

    SEND = "message/send"
    STREAM = "message/stream"
    GET_TASK = "tasks/get"
    CANCEL_TASK = "tasks/cancel"
    RESUBSCRIBE = "tasks/resubscribe"
    SET_PUSH_CONFIG = "tasks/pushNotificationConfig/set"
    GET_PUSH_CONFIG = "tasks/pushNotificationConfig/get"
    LIST_PUSH_CONFIG = "tasks/pushNotificationConfig/list"
    DELETE_PUSH_CONFIG = "tasks/pushNotificationConfig/delete"
    EXTENDED_CARD = "agent/getAuthenticatedExtendedCard"


@dataclass(frozen=True, slots=True)
class IncomingMessage:
    """One message admitted by the A2A 0.3 schema."""

    message: Message

    @classmethod
    def from_params(cls, params: msgspec.Raw) -> IncomingMessage:
        """Read the message or refuse parameters outside the A2A 0.3 schema."""
        try:
            return cls(MessageSendParams.model_validate_json(bytes(params)).message)
        except ValidationError as exc:
            location = exc.errors(include_input=False, include_url=False, include_context=False)[0][
                "loc"
            ]
            path = ".".join(("params", *map(str, location[:3])))
            raise RpcFault.invalid_params(
                f"'{path}' does not match the A2A 0.3 message schema"
            ) from None

    def thread_id(self) -> str:
        """Read the context ID, minting one when absent or empty.

        Raises:
            RpcFault: ``-32001`` for a non-empty task ID, checked first.
                ``-32602`` for a context ID longer than the conversation limit.
        """
        if self.message.task_id:
            raise RpcFault.task_not_found("no task is retained; omit 'params.message.taskId'")
        context_id = self.message.context_id
        if not context_id:
            return uuid4().hex
        if len(context_id) > CONVERSATION_ID_MAX_LENGTH:
            raise RpcFault.invalid_params(
                "'params.message.contextId' must be a string of at most "
                f"{CONVERSATION_ID_MAX_LENGTH} characters"
            )
        return context_id

    def prompt(self, *, max_bytes: int) -> str:
        """Join text parts and apply the prompt's UTF-8 byte limit.

        Raises:
            RpcFault: ``-32005`` for any non-text part, ``-32602`` for an empty
                parts list or a prompt that exceeds the limit.
        """
        texts: list[str] = []
        for part in self.message.parts:
            content = part.root
            if not isinstance(content, TextPart):
                raise RpcFault.content_type_not_supported()
            texts.append(content.text)
        if not texts:
            raise RpcFault.invalid_params("'params.message.parts' must carry a text part")
        prompt = "".join(texts)
        if len(prompt.encode("utf-8")) > max_bytes:
            raise RpcFault.invalid_params(
                f"the prompt exceeds the maximum accepted size ({max_bytes} bytes)"
            )
        return prompt


@dataclass(frozen=True, slots=True)
class Call:
    """One decoded JSON-RPC call against one published agent."""

    agent: PublishedAgent
    envelope: RpcEnvelope
    identity: Identity

    def response(self, result: object) -> Response:
        """Answer a result with the request ID."""
        return AgentJSONResponse(content=self.envelope.result(result))

    def frame(self, event: Mapping[str, object]) -> bytes:
        """Encode one streamed A2A event in its own JSON-RPC response frame."""
        return _DATA_PREFIX + ENCODER.encode(self.envelope.result(event)) + _FRAME_SUFFIX


@dataclass(frozen=True, slots=True)
class A2AMethods:
    """The A2A methods every published agent answers, over one host.

    Args:
        host: Entered host serving the agents.
        config: The ``ai:`` section; ``max_prompt_bytes`` caps each prompt.
        prefix: Path prefix the A2A surface is mounted under, for the span route.
        observability: Runtime emitting one span per run.
    """

    host: AgentHost
    config: AiConfig
    prefix: str
    observability: Observability

    async def dispatch(self, call: Call) -> Response:
        """Serve the requested method or refuse it with the appropriate JSON-RPC fault.

        Raises:
            RpcFault: ``-32600`` for a malformed envelope, ``-32601`` for an unknown
                method, or the A2A 0.3 error for a method the endpoint cannot serve.
        """
        name = call.envelope.require_call()
        try:
            method = A2AMethodName(name)
        except ValueError:
            raise RpcFault.method_not_found(name) from None
        match method:
            case A2AMethodName.SEND:
                return await self._send_message(call)
            case A2AMethodName.STREAM:
                return await self._stream_message(call)
            case A2AMethodName.GET_TASK | A2AMethodName.CANCEL_TASK | A2AMethodName.RESUBSCRIBE:
                raise RpcFault.task_not_found("no task is retained")
            case A2AMethodName.EXTENDED_CARD:
                raise RpcFault.unsupported(method.value)
            case (
                A2AMethodName.SET_PUSH_CONFIG
                | A2AMethodName.GET_PUSH_CONFIG
                | A2AMethodName.LIST_PUSH_CONFIG
                | A2AMethodName.DELETE_PUSH_CONFIG
            ):
                raise RpcFault.push_not_supported()

    def _read_message(self, call: Call) -> tuple[str, str]:
        """Return the prompt and thread ID before any span opens.

        A message that continues a task or names a malformed thread is refused on
        that ground even with no text part.
        """
        message = IncomingMessage.from_params(call.envelope.params)
        thread_id = message.thread_id()
        return message.prompt(max_bytes=self.config.max_prompt_bytes), thread_id

    async def _send_message(self, call: Call) -> Response:
        """``message/send``: one run, one terminal task."""
        name = call.agent.name
        prompt, context_id = self._read_message(call)
        span = self.observability.open_span(
            Scope.AGENT,
            "agent_run",
            trace_id=get_trace_id(),
            route=f"{self.prefix}/{name}",
            method="POST",
            status_code=200,
            agent=name,
            mechanism=call.identity.mechanism,
        )
        try:
            with span.end_on_exit(), span.as_current():
                result = await self.host.projected_run(
                    span, name, prompt, identity=call.identity, conversation_id=context_id
                )
        except AgentRunError as exc:
            _logger.warning(
                AiEvent.RUN_FAILED,
                extra={AiKey.AGENT: name, LogField.ERROR_CODE: exc.code.value},
                exc_info=exc,
            )
            raise RpcFault.run_failed(exc.code) from exc
        projection = A2ARunProjection(
            task_id=uuid4().hex, context_id=context_id, max_steps=call.agent.max_steps
        )
        return call.response(projection.completed_task(result.output))

    async def _stream_message(self, call: Call) -> Response:
        """``message/stream``: the run's events, as SSE."""
        prompt, context_id = self._read_message(call)
        task_id = uuid4().hex

        return EventStreamResponse(
            self._run_frames(call, prompt, task_id=task_id, context_id=context_id)
        )

    async def _run_frames(
        self, call: Call, prompt: str, *, task_id: str, context_id: str
    ) -> AsyncGenerator[bytes]:
        """Project one run onto A2A frames under its span, terminal failure included."""
        projection = A2ARunProjection(
            task_id=task_id, context_id=context_id, max_steps=call.agent.max_steps
        )
        span = self.observability.open_span(
            Scope.AGENT,
            "agent_run",
            trace_id=get_trace_id(),
            route=f"{self.prefix}/{call.agent.name}",
            method="POST",
            agent=call.agent.name,
            mechanism=call.identity.mechanism,
        )
        with span.end_on_exit():
            yield call.frame(projection.submitted_task())
            try:
                async with self.host.run_stream(
                    call.agent.name, prompt, identity=call.identity, conversation_id=context_id
                ) as events:
                    async for event in self.host.projected_events(call.agent.name, events):
                        for projected in projection.project(event):
                            yield call.frame(projected)
            except Exception as exc:
                _logger.warning(AiEvent.STREAM_FAILED, exc_info=exc)
                for projected in projection.project(ErrorEvent.from_exception(exc)):
                    yield call.frame(projected)
