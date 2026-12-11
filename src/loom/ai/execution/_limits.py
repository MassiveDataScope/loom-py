"""Per-run limits enforced over an engine's event stream.

Keeps the whole limit vocabulary out of the lifecycle: a breach of
``run_timeout_ms``, ``tool_timeout_ms`` or ``max_iterations`` becomes the
stream's terminal :class:`~loom.ai.abc.ErrorEvent`, which the host turns
back into an :class:`~loom.ai.errors.AgentRunError`.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, AsyncIterator, Callable

import anyio.lowlevel
from anyio import ClosedResourceError

from loom.ai.abc import (
    TERMINAL_EVENTS,
    AgentEvent,
    ErrorEvent,
    ToolCallEvent,
    ToolResultEvent,
)
from loom.ai.declarative import PolicySpec
from loom.ai.errors import AgentRunErrorCode


class RunSupervisor:
    """Enforces the per-run limits of one plan over its event stream.

    Keeps the whole limit vocabulary in one place so ``/run`` and ``/stream``
    share a single code path: a breach becomes the stream's terminal
    :class:`~loom.ai.abc.ErrorEvent`, which ``run()`` turns back into an
    :class:`AgentRunError`.

    Args:
        policies: Validated execution limits of the plan being run.
        expire: Synchronous callback that stops the run and publishes the timeout.
    """

    def __init__(self, policies: PolicySpec, expire: Callable[[ErrorEvent], None]) -> None:
        self._loop = asyncio.get_running_loop()
        self._expire = expire
        self._expired = False
        self._run_deadline = self._loop.time() + policies.run_timeout_ms / 1000
        self._policies = policies
        self._tool_deadline: float | None = None
        self._pending_tool: str | None = None
        self._pending_call: str | None = None
        self._iterations = 0
        self.terminated = False

    async def events(
        self, engine_events: AsyncIterator[AgentEvent]
    ) -> AsyncGenerator[AgentEvent, None]:
        """Forward engine events with a deadline armed only during each pull."""
        iterator = engine_events.__aiter__()
        while True:
            await self._expire_if_overdue()
            timer = self._loop.call_at(self.deadline, self._report_expiry)
            try:
                event = await anext(iterator)
            except StopAsyncIteration:
                return
            finally:
                timer.cancel()
            if self._expired:
                raise ClosedResourceError
            breach = self.observe(event)
            if breach is not None:
                yield breach
                return
            yield event
            if self.terminated:
                return

    async def _expire_if_overdue(self) -> None:
        """Expire the run now if its deadline passed while it was not pulling.

        A timer armed for a past time fires only after an engine that resumes at
        once has already answered, so the expiry is reported here and the
        cancellation it requests is taken at this checkpoint, before the pull.
        """
        if self._loop.time() >= self.deadline:
            self._report_expiry()
            await anyio.lowlevel.checkpoint()

    def _report_expiry(self) -> None:
        self._expired = True
        self._expire(self.timeout_event())

    @property
    def deadline(self) -> float:
        """Absolute loop time the next event must arrive before."""
        if self._tool_deadline is None:
            return self._run_deadline
        return min(self._run_deadline, self._tool_deadline)

    def timeout_event(self) -> ErrorEvent:
        """Return the terminal event of an expired deadline, naming what expired."""
        tool_expired = (
            self._pending_tool is not None
            and self._tool_deadline is not None
            and self._tool_deadline <= self._run_deadline
        )
        if tool_expired:
            return ErrorEvent(
                code=AgentRunErrorCode.TOOL_TIMEOUT,
                message=(
                    f"tool {self._pending_tool!r} exceeded tool_timeout_ms "
                    f"({self._policies.tool_timeout_ms})"
                ),
            )
        return ErrorEvent(
            code=AgentRunErrorCode.RUN_TIMEOUT,
            message=f"run exceeded run_timeout_ms ({self._policies.run_timeout_ms})",
        )

    def observe(self, event: AgentEvent) -> ErrorEvent | None:
        """Account for one event and return the terminal event of a breach.

        Args:
            event: Event just produced by the engine.

        Returns:
            The terminal :class:`~loom.ai.abc.ErrorEvent` when a limit is
            breached, ``None`` when the event may be forwarded.
        """
        if type(event) is ToolCallEvent:
            return self._observe_tool_call(event)
        if type(event) is ToolResultEvent:
            self._observe_tool_result(event)
            return None
        self.terminated = type(event) in TERMINAL_EVENTS
        return None

    def _observe_tool_call(self, event: ToolCallEvent) -> ErrorEvent | None:
        self._iterations += 1
        if self._iterations > self._policies.max_iterations:
            return ErrorEvent(
                code=AgentRunErrorCode.MAX_ITERATIONS_EXCEEDED,
                message=f"run exceeded max_iterations ({self._policies.max_iterations})",
            )
        self._pending_tool = event.tool
        self._pending_call = event.call_id
        self._tool_deadline = self._loop.time() + self._policies.tool_timeout_ms / 1000
        return None

    def _observe_tool_result(self, event: ToolResultEvent) -> None:
        if event.call_id != self._pending_call:
            return
        self._pending_tool = None
        self._pending_call = None
        self._tool_deadline = None


async def cancel_task(task: asyncio.Task[None]) -> None:
    """Cancel an owned background task and wait for it to actually stop.

    The ``CancelledError`` is swallowed only when it belongs to *task*. If it
    arrived because the caller itself was cancelled while awaiting, it is
    re-raised: absorbing that one would break the cooperative cancellation of
    whoever is shutting this host down, and the shutdown would appear to
    succeed while its caller kept running.

    Args:
        task: Background task this host owns.
    """
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        if not task.cancelled():
            raise
