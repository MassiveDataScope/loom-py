"""Pending job dispatches, delegated to the post-commit channel."""

from __future__ import annotations

from collections.abc import Callable, Hashable
from contextvars import ContextVar
from typing import Any

from loom.core.engine.post_commit import ActionT, PostCommitChannel
from loom.core.errors import InvalidUse
from loom.core.execution import ExecutionContext
from loom.core.stores.uow.scope import InvocationScope


class PendingDispatches:
    """Queue dispatches on the invocation channel or a per-context fallback.

    The executor drains the invocation channel after the unit of work closes.
    Hand-driven callers can flush the fallback channel. A read-only execution
    refuses dispatches with :class:`~loom.core.errors.UndeclaredStoreWrite`.
    """

    __slots__ = ("_fallback",)

    def __init__(self) -> None:
        self._fallback: ContextVar[PostCommitChannel | None] = ContextVar(
            "_loom_pending_dispatches", default=None
        )

    def _fallback_channel(self) -> PostCommitChannel:
        """Return the fallback channel, creating it on first use in this context."""
        channel = self._fallback.get()
        if channel is None:
            channel = PostCommitChannel(requeue_on_cancel=True)
            self._fallback.set(channel)
        return channel

    def enqueue(self, fn: Callable[[], Any]) -> None:
        """Register a dispatch callable to run after the current UoW commits.

        In inline mode ``fn`` is an async coroutine method.
        :meth:`flush` handles both transparently.

        Args:
            fn: Zero-argument callable.  May return ``None`` (sync) or a
                coroutine (async).
        """
        self._target_channel().enqueue(fn)

    def enqueue_publish(self, fn: Callable[[], Any]) -> None:
        """Register a broker send to run, shielded, after the current UoW commits."""
        self._target_channel().enqueue_publish(fn)

    def publish_group(self, key: Hashable, create: Callable[[], ActionT]) -> ActionT:
        """Return the channel's grouped publish action under ``key``."""
        return self._target_channel().publish_group(key, create)

    def _target_channel(self) -> PostCommitChannel:
        """Return the channel that owns new dispatches in this context."""
        bound = InvocationScope.store_channel()
        return self._fallback_channel() if bound is None else bound

    async def flush(self) -> None:
        """Execute all pending dispatches queued outside an execution and clear them.

        Sync callables (Celery ``send_task``) are called directly.
        Async callables (inline runner) are awaited.  Nothing committed here:
        the failures are reported as ``committed=False``.

        Raises:
            InvalidUse: If called inside an execution.  The executor owns the
                drain of its post-commit channel and runs it once the unit of
                work has closed.
            loom.core.errors.PostCommitError: If any dispatch raised;
                the remaining dispatches still run.
        """
        if PostCommitChannel.active_channel() is not None and not ExecutionContext.has_ended():
            raise InvalidUse(
                "flush_pending_dispatches() cannot run inside an execution: "
                "UseCaseExecutor owns the post-commit channel and drains it "
                "after the unit of work closes."
            )
        channel = self._fallback.get()
        if channel is None:
            return
        await channel.drain(committed=False)

    def clear(self) -> None:
        """Discard queued job dispatches and publishes while keeping cache invalidations.

        Inside an invocation the executor owns, those of every store of the
        invocation and those no store holds; elsewhere those of the bound channel,
        or of the fallback one. The priority lane stays: its cache invalidations
        describe writes that may still commit. Jobs registered during a failed
        transaction must not be sent to the broker.
        """
        bound = PostCommitChannel.active_channel()
        channels = [self._fallback.get() if bound is None else bound]
        scope = InvocationScope.find_current()
        if scope is not None:
            channels.extend(scope.channels())
        for channel in channels:
            if channel is not None:
                channel.discard_dispatches()


pending_dispatches = PendingDispatches()
