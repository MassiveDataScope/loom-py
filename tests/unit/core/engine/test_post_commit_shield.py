"""A cancellation after a commit must not strand a queued invalidation.

Before the transaction deferral existed, a bump was durable the instant the
wrapped write returned. Once bumps are queued and drained after the commit,
a cancellation landing between "commit returned" and "the drain finished"
would abort the drain and leave its remaining actions queued on a local
``channel`` variable nobody ever drains again — a committed write that
silently loses its cache invalidation. The channel's priority lane
(``enqueue_priority``, what ``CachedRepository`` queues its own bump
through) runs shielded inside :meth:`PostCommitChannel.drain` so this
cannot occur.

The plain lane (``enqueue``, what job dispatches use) is deliberately left
as cancellable as before: shielding it would make an inline job body — a
full nested use-case execution with no framework-imposed timeout —
uncancellable for as long as it ran. The second test below pins that this
lane's cancellability was not accidentally widened by the priority lane's
shield.
"""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from loom.core.engine.compiler import UseCaseCompiler
from loom.core.engine.executor import UseCaseExecutor
from loom.core.engine.post_commit import PostCommitChannel
from loom.core.job.context import pending_dispatches
from loom.core.stores.catalog import DEFAULT_STORE
from loom.core.stores.uow.coordinator import OrderedCommits
from loom.core.use_case.use_case import UseCase

from ._lifecycle_doubles import Log, StubUnitOfWorkFactory


class _GatedAction(UseCase[Any, str]):
    """Commits, then queues an action that blocks on a gate and reports how it ended."""

    def __init__(self, gate: asyncio.Event) -> None:
        self._gate = gate
        self.started = asyncio.Event()
        self.finished = asyncio.Event()
        self.cancelled = asyncio.Event()

    async def _blocked(self) -> None:
        self.started.set()
        try:
            await self._gate.wait()
        except asyncio.CancelledError:
            self.cancelled.set()
            raise
        self.finished.set()

    async def ended(self) -> None:
        """Wait, bounded, until the queued action finished or was cancelled."""
        waits = [
            asyncio.create_task(self.finished.wait()),
            asyncio.create_task(self.cancelled.wait()),
        ]
        try:
            async with asyncio.timeout(1):
                await asyncio.wait(waits, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for wait in waits:
                wait.cancel()


class _SlowPriorityAction(_GatedAction):
    """Queues the gated action on the shielded priority lane."""

    async def execute(self, value: str) -> str:
        channel = PostCommitChannel.active_channel()
        assert channel is not None
        channel.enqueue_priority(self._blocked)
        return value


class _SlowDispatch(_GatedAction):
    """Queues the gated action as a plain, cancellable dispatch."""

    async def execute(self, value: str) -> str:
        pending_dispatches.enqueue(self._blocked)
        return value


class TestPostCommitShield:
    @pytest.mark.parametrize(
        ("use_case", "finishes"),
        [(_SlowPriorityAction, True), (_SlowDispatch, False)],
        ids=["shielded-priority", "cancellable-dispatch"],
    )
    async def test_cancellation_after_commit_respects_the_lane(
        self, use_case: type[_GatedAction], finishes: bool
    ) -> None:
        log, gate = Log(), asyncio.Event()
        executor = UseCaseExecutor(
            UseCaseCompiler(),
            coordinator=OrderedCommits({DEFAULT_STORE: StubUnitOfWorkFactory(log)}),
        )
        action = use_case(gate)
        task = asyncio.create_task(executor.execute(action, params={"value": "x"}))
        try:
            async with asyncio.timeout(1):
                await action.started.wait()
            assert "uow.commit" in log.entries

            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                async with asyncio.timeout(1):
                    await task
        finally:
            gate.set()
            task.cancel()
        await action.ended()

        assert action.finished.is_set() is finishes

    async def test_a_cancellation_before_any_commit_still_aborts_normally(self) -> None:
        """No lane, no shield, applies before a unit of work has committed anything."""
        log = Log()
        factory = StubUnitOfWorkFactory(log)
        executor = UseCaseExecutor(
            UseCaseCompiler(), coordinator=OrderedCommits({DEFAULT_STORE: factory})
        )

        entered = asyncio.Event()

        class _Hang(UseCase[Any, str]):
            async def execute(self, value: str) -> str:
                entered.set()
                await asyncio.Event().wait()
                return value

        task = asyncio.create_task(executor.execute(_Hang(), params={"value": "x"}))
        async with asyncio.timeout(1):
            await entered.wait()
        task.cancel()

        with pytest.raises(asyncio.CancelledError):
            async with asyncio.timeout(1):
                await task

        assert "uow.commit" not in log.entries
        assert "uow.rollback" in log.entries
