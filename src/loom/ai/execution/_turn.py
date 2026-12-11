"""A run task, its event stream, and its application callbacks."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncGenerator, AsyncIterator, Coroutine
from dataclasses import dataclass, field
from typing import Any, Final, Self

import anyio
import anyio.lowlevel
import msgspec
from anyio.streams.memory import MemoryObjectReceiveStream, MemoryObjectSendStream

from loom.ai.abc import TERMINAL_EVENTS, AgentEvent, Conversation, ErrorEvent, FinalEvent
from loom.ai.compiler._plan import (
    HOOK_MESSAGES_FIELD,
    HOOK_OUTPUT_FIELD,
    AgentPlan,
    CompiledConversation,
    CompiledOutputHook,
    CompiledUseCaseCall,
)
from loom.ai.errors import (
    CONVERSATION_LOAD_FAILED_MESSAGE,
    CONVERSATION_LOAD_TIMEOUT_MESSAGE,
    DENIALS,
    DENIED_MESSAGE,
    HOOK_FAILED_MESSAGE,
    NO_TERMINAL_MESSAGE,
    AgentRunError,
    AgentRunErrorCode,
)
from loom.ai.event import AiEvent, AiKey
from loom.core.concurrency import discard_outcome, held_task
from loom.core.errors import InternalError, InvalidType, InvalidUse, InvalidValue
from loom.core.identity import Identity
from loom.core.use_case.invoker import ApplicationInvoker

_logger = logging.getLogger(__name__)

_CANCEL_GRACE_S: Final[float] = 1.0
"""Time a bounded use case cut at its bound gets to observe its cancellation."""


@dataclass(frozen=True, slots=True)
class TurnCallbacks:
    """One admitted run, with the conversation loader and the output hook it executes.

    Args:
        plan: Compiled plan being run.
        identity: Caller the run and its use cases execute as.
        interaction_id: Identifier minted at admission.
        conversation_id: Opaque value the caller supplied, or ``None``.
        invoker: The application's invoker, resolved at start-up; ``None``
            only when no plan declares a hook, a loader or a use case.
    """

    plan: AgentPlan
    identity: Identity
    interaction_id: str
    conversation_id: str | None
    invoker: ApplicationInvoker | None

    @property
    def wind_down_s(self) -> float:
        """Time a run has to finish its bounded step and close."""
        return self.plan.policies.tool_timeout_ms / 1000 + 2 * _CANCEL_GRACE_S

    @property
    def log_fields(self) -> dict[str, str]:
        """Log correlation fields shared by the run and its steps."""
        return {AiKey.AGENT: self.plan.name, AiKey.INTERACTION: self.interaction_id}

    def command(self, accepted: frozenset[str], **extra: object) -> dict[str, Any]:
        """Build the command a use case of the run receives, filtered to its Input's names.

        Args:
            accepted: Internal names the Input declares.
            **extra: Names offered beside the run context.

        Returns:
            The payload ``from_payload`` will decode.
        """
        offered: dict[str, Any] = {
            "conversation_id": self.conversation_id,
            "interaction_id": self.interaction_id,
            "subject": self.identity.subject,
            "mechanism": self.identity.mechanism,
            "agent": self.plan.name,
            **extra,
        }
        return {name: value for name, value in offered.items() if name in accepted}

    def hook_command(self, final: FinalEvent, accepted: frozenset[str]) -> dict[str, Any]:
        """Build the command the hook use case receives, filtered to its Input's names.

        Args:
            final: Terminal event of the run, carrying its output and messages.
            accepted: Internal names the Input declares.

        Returns:
            The payload ``from_payload`` will decode; the output is nested
            under ``output`` and the run's new messages under ``messages``.
        """
        plan = self.plan
        extra: dict[str, object] = {
            HOOK_MESSAGES_FIELD: final.messages,
            "provider": plan.inference.provider,
            "model": plan.inference.model,
        }
        if HOOK_OUTPUT_FIELD in accepted:
            extra[HOOK_OUTPUT_FIELD] = plan.output.loom_type.to_builtins(final.output)
        return self.command(accepted, **extra)

    async def conversation(self) -> Conversation | None:
        """Load the conversation the run continues, or ``None`` when it is single-shot.

        Returns:
            The conversation the engine receives, or ``None`` when the plan
            declares no loader or the run carries no ``conversation_id``.

        Raises:
            AgentRunError: ``CONVERSATION_LOAD_TIMEOUT`` when the loader is cut
                at ``tool_timeout_ms`` or raises a ``TimeoutError`` of its own;
                ``CONVERSATION_LOAD_FAILED`` when it raises anything else,
                returns anything but ``bytes | None``, or returns more than
                ``policies.max_history_bytes``; ``UNAUTHORIZED`` on an
                application denial.  Its ``usage`` is ``None``.
        """
        loader = self.plan.conversation
        if loader is None or self.conversation_id is None:
            return None
        try:
            raw = await self.bounded(loader, self.command(loader.accepted))
            history = self.history(loader, raw)
        except TimeoutError as exc:
            raise self.failure(
                exc,
                loader,
                code=AgentRunErrorCode.CONVERSATION_LOAD_TIMEOUT,
                message=CONVERSATION_LOAD_TIMEOUT_MESSAGE,
            ) from exc
        except Exception as exc:
            raise self.failure(
                exc,
                loader,
                code=AgentRunErrorCode.CONVERSATION_LOAD_FAILED,
                message=CONVERSATION_LOAD_FAILED_MESSAGE,
            ) from exc
        return Conversation(conversation_id=self.conversation_id, history=history)

    async def events(self, events: AsyncIterator[AgentEvent]) -> AsyncGenerator[AgentEvent, None]:
        """Forward a supervised stream, running the hook at its terminal event.

        Args:
            events: The supervised event stream of the run.

        Yields:
            The run's events; the terminal one carries ``interaction_id`` and,
            for a ``final`` event, the hook's result or the hook's failure.  A
            stream exhausted without a terminal event ends with a
            ``PROVIDER_UNAVAILABLE`` error.
        """
        async for event in events:
            if type(event) is ErrorEvent:
                yield self.terminal_error(event)
                return
            if type(event) is FinalEvent:
                yield await self.terminal(event)
                return
            yield event
        yield ErrorEvent(
            code=AgentRunErrorCode.PROVIDER_UNAVAILABLE,
            message=NO_TERMINAL_MESSAGE.format(agent=self.plan.name),
            interaction_id=self.interaction_id,
        )

    def terminal_error(self, event: ErrorEvent) -> ErrorEvent:
        """Attach this run's interaction ID to its terminal error."""
        return msgspec.structs.replace(event, interaction_id=self.interaction_id)

    async def terminal(self, final: FinalEvent) -> FinalEvent | ErrorEvent:
        """Run the hook, if any, and produce the stream's terminal event.

        Args:
            final: The engine's terminal event.

        Returns:
            *final* with the run's ``interaction_id`` and the hook's result, or
            the ``HOOK_FAILED`` error event when the hook failed.
        """
        hook: CompiledOutputHook | None = self.plan.on_output
        if hook is None:
            return msgspec.structs.replace(final, interaction_id=self.interaction_id)
        try:
            result = await self.bounded(hook, self.hook_command(final, hook.accepted))
        except Exception as exc:
            error = self.failure(
                exc, hook, code=AgentRunErrorCode.HOOK_FAILED, message=HOOK_FAILED_MESSAGE
            )
            return ErrorEvent(
                code=error.code,
                message=str(error),
                interaction_id=self.interaction_id,
                usage=final.usage,
            )
        return msgspec.structs.replace(
            final, interaction_id=self.interaction_id, hook_result=result
        )

    async def bounded(self, call: CompiledUseCaseCall, command: dict[str, Any]) -> object:
        """Run *call*'s use case shielded from run cancellation and bounded by ``tool_timeout_ms``.

        The sequence holds even if the run is cancelled: wait until
        the bound, cut the use case if it still runs, wait until the bound
        plus its grace for it to wind down, then account for its outcome.

        Args:
            call: The compiled hook or loader.
            command: The payload its Input decodes.

        Returns:
            What the use case returned.

        Raises:
            asyncio.CancelledError: The run's first cancellation, if any
                arrived; raised only once the use case ended, or was cut at
                the bound and had its grace to wind down.  A cancellation is
                held, never acted on: it changes neither phase nor deadline.
            TimeoutError: When the use case was cut at the bound.
            RuntimeError: When the use case ended cancelled without being cut.
            InvalidUse: When the host holds no application invoker.
            Exception: Whatever the use case raised.
        """
        deadline = asyncio.get_running_loop().time() + self.plan.policies.tool_timeout_ms / 1000
        task = asyncio.ensure_future(self._invoke(call, command))
        held_while_running = await wait_holding_cancellations(task, deadline)
        cut = task.cancel()
        held_while_winding_down = await wait_holding_cancellations(task, deadline + _CANCEL_GRACE_S)
        consumer_left = held_while_running or held_while_winding_down
        if consumer_left is None and not cut:
            if task.cancelled():
                raise InternalError(f"the {call.step} was cancelled internally")
            return task.result()
        self._account(task, call)
        if consumer_left is not None:
            raise consumer_left
        raise TimeoutError(f"the {call.step} exceeded tool_timeout_ms")

    def failure(
        self,
        exc: BaseException,
        call: CompiledUseCaseCall,
        *,
        code: AgentRunErrorCode,
        message: str,
    ) -> AgentRunError:
        """Map a failure of *call* to the coded error the caller receives.

        Args:
            exc: What the bounded step raised.
            call: The compiled hook or loader that failed.
            code: Code of the generic failure.
            message: Fixed client text of the generic failure.

        Returns:
            An ``AgentRunError`` keeping its own code and text, ``UNAUTHORIZED``
            for an application denial, else *code* and *message* with the
            detail logged server-side; always carrying ``interaction_id`` and
            no ``usage``.
        """
        if isinstance(exc, AgentRunError):
            return AgentRunError(exc.code, str(exc), interaction_id=self.interaction_id)
        if isinstance(exc, DENIALS):
            return AgentRunError(
                AgentRunErrorCode.UNAUTHORIZED, DENIED_MESSAGE, interaction_id=self.interaction_id
            )
        _logger.exception(AiEvent.STEP_FAILED, extra=self._step_fields(call))
        return AgentRunError(code, message, interaction_id=self.interaction_id)

    def _step_fields(self, call: CompiledUseCaseCall) -> dict[str, str]:
        return {AiKey.STEP: call.step, **self.log_fields}

    def history(self, loader: CompiledConversation, value: object) -> bytes | None:
        """Accept the loader's ``None`` or ``bytes`` within ``max_history_bytes``.

        Args:
            loader: The compiled loader that returned *value*.
            value: What the loader use case returned.

        Returns:
            The history the engine receives, untouched.

        Raises:
            TypeError: *value* is neither ``bytes`` nor ``None``.
            ValueError: *value* is longer than ``policies.max_history_bytes``.
        """
        if value is None:
            return None
        if not isinstance(value, bytes):
            raise InvalidType(
                f"{loader.step} returned {type(value).__name__}, expected bytes or None"
            )
        bound = self.plan.policies.max_history_bytes
        if len(value) > bound:
            raise InvalidValue(
                f"{loader.step} returned more bytes than max_history_bytes ({bound}) allows"
            )
        return value

    async def _invoke(self, call: CompiledUseCaseCall, command: dict[str, Any]) -> object:
        if self.invoker is None:
            raise InvalidUse("the container holds no ApplicationInvoker")
        return await self.invoker.invoke(call.use_case, params=None, payload=command)

    def _account(self, task: asyncio.Future[object], call: CompiledUseCaseCall) -> None:
        """Cut *task* if it is still running, and log how it ended without its consumer."""
        if not task.done():
            task.cancel()
            task.add_done_callback(discard_outcome)
            _logger.warning(AiEvent.STEP_CANCELLED_AT_BOUND, extra=self._step_fields(call))
            return
        if task.cancelled():
            return
        if task.exception() is not None:
            _logger.error(
                AiEvent.STEP_FAILED_AFTER_CONSUMER_LEFT,
                extra=self._step_fields(call),
                exc_info=task.exception(),
            )
            return
        _logger.info(AiEvent.STEP_COMPLETED_AFTER_CONSUMER_LEFT, extra=self._step_fields(call))


@dataclass(slots=True)
class RunStream:
    """One run in its own task, handing events to a single consumer."""

    events: MemoryObjectReceiveStream[AgentEvent]
    outbox: MemoryObjectSendStream[AgentEvent]
    callbacks: TurnCallbacks
    task: asyncio.Task[None] = field(init=False)
    finished: bool = field(default=False, init=False)
    outcome_seen: bool = field(default=False, init=False)
    stopped: bool = field(default=False, init=False)
    expiry: ErrorEvent | None = field(default=None, init=False)

    def start(self, production: Coroutine[Any, Any, None]) -> None:
        """Start the run and close the outbox when production ends."""
        self.task = held_task(production)
        self.task.add_done_callback(lambda _: self.outbox.close())

    def expire(self, event: ErrorEvent) -> None:
        """Stop the run and expose its terminal timeout behind buffered events."""
        if self.stopped:
            return
        self._stop()
        self.expiry = self.callbacks.terminal_error(event)
        self.outbox.close()

    def _stop(self) -> None:
        if not self.stopped:
            self.stopped = True
            self.task.cancel()

    def __aiter__(self) -> Self:
        return self

    async def __anext__(self) -> AgentEvent:
        if self.finished:
            raise StopAsyncIteration
        try:
            try:
                event = self.events.receive_nowait()
            except anyio.WouldBlock:
                event = await self.events.receive()
        except anyio.EndOfStream:
            self.finished = True
            if self.expiry is not None:
                return self.expiry
            self.outcome_seen = True
            self.task.result()
            raise StopAsyncIteration from None
        if isinstance(event, TERMINAL_EVENTS):
            self.finished = True
        return event

    async def settle(self) -> asyncio.CancelledError | None:
        """Cancel unfinished production and wait for cleanup up to the wind-down bound.

        A deadline may have already cancelled the run. Any unfinished cleanup
        is abandoned at the bound.

        Returns:
            The first consumer cancellation that arrived while waiting, held
            natively or pending in an ``anyio`` scope, or ``None``.
        """
        if not self.finished:
            self._stop()
        bound = asyncio.get_running_loop().time() + self.callbacks.wind_down_s
        held = await wait_holding_cancellations(self.task, bound)
        self.events.close()
        self._account()
        if held is None:
            try:
                await anyio.lowlevel.checkpoint_if_cancelled()
            except asyncio.CancelledError as pending:  # NOSONAR S7497
                held = pending
        return held

    def _account(self) -> None:
        if not self.task.done():
            self._stop()
            self.task.add_done_callback(self._log_failure)
            _logger.warning(AiEvent.RUN_ABANDONED_AT_BOUND, extra=self.callbacks.log_fields)
            return
        if not self.outcome_seen:
            self._log_failure(self.task)

    def _log_failure(self, task: asyncio.Task[None]) -> None:
        if not task.cancelled() and (failure := task.exception()) is not None:
            _logger.error(
                AiEvent.RUN_FAILED_AFTER_CONSUMER_LEFT,
                extra=self.callbacks.log_fields,
                exc_info=failure,
            )


async def wait_holding_cancellations(
    task: asyncio.Future[Any], until: float
) -> asyncio.CancelledError | None:
    """Wait for *task* until *until*, holding every cancellation that arrives meanwhile.

    The ``anyio`` shield keeps a cancelled scope from redelivering its
    cancellation at every loop iteration.

    Returns:
        The first cancellation held, or ``None`` when none arrived.
    """
    loop = asyncio.get_running_loop()
    held: asyncio.CancelledError | None = None
    with anyio.CancelScope(shield=True):
        while not task.done() and (remaining := until - loop.time()) > 0:
            try:
                await asyncio.wait({task}, timeout=remaining)
            except asyncio.CancelledError as cancellation:  # NOSONAR S7497
                held = held or cancellation
    return held
