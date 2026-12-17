"""Pending-dispatch helpers, inside and outside an execution."""

from __future__ import annotations

import asyncio
from collections.abc import Iterator

import pytest

from loom.core.engine.post_commit import PostCommitChannel
from loom.core.errors import PostCommitError
from loom.core.job.context import pending_dispatches


@pytest.fixture
def bound_channel() -> Iterator[PostCommitChannel]:
    """Stand in for the channel the executor binds for the duration of an execution."""
    channel = PostCommitChannel()
    token = PostCommitChannel.bind_channel(channel)
    try:
        yield channel
    finally:
        PostCommitChannel.reset_channel(token)


class TestPendingDispatches:
    async def test_add_and_flush_sync_callable(self) -> None:
        calls: list[str] = []
        pending_dispatches.enqueue(lambda: calls.append("a"))
        pending_dispatches.enqueue(lambda: calls.append("b"))
        await pending_dispatches.flush()
        assert calls == ["a", "b"]

    async def test_flush_clears_queue(self) -> None:
        pending_dispatches.enqueue(lambda: None)
        await pending_dispatches.flush()
        # second flush should be a no-op
        calls: list[str] = []
        pending_dispatches.enqueue(lambda: calls.append("x"))
        await pending_dispatches.flush()
        assert calls == ["x"]

    async def test_flush_empty_queue_is_noop(self) -> None:
        await pending_dispatches.flush()  # must not raise

    async def test_flush_async_callable_is_awaited(self) -> None:
        calls: list[str] = []

        async def _async_fn() -> None:
            await asyncio.sleep(0)
            calls.append("async")

        pending_dispatches.enqueue(_async_fn)
        await pending_dispatches.flush()
        assert calls == ["async"]

    @pytest.mark.parametrize(
        "job",
        [
            pytest.param("should-not-run", id="clear_discards_without_executing"),
            pytest.param(
                "must-not-run", id="clear_outside_an_execution_still_discards_the_fallback"
            ),
        ],
    )
    async def test_clear_discards_the_job(self, job: str) -> None:
        calls: list[str] = []
        pending_dispatches.enqueue(lambda: calls.append(job))
        pending_dispatches.clear()
        await pending_dispatches.flush()
        assert calls == []

    async def test_contextvar_isolated_between_tasks(self) -> None:
        """Each asyncio task must have its own independent pending queue."""
        task_calls: dict[str, list[str]] = {"a": [], "b": []}

        async def task_a() -> None:
            pending_dispatches.enqueue(lambda: task_calls["a"].append("a"))
            await pending_dispatches.flush()

        async def task_b() -> None:
            pending_dispatches.enqueue(lambda: task_calls["b"].append("b"))
            await pending_dispatches.flush()

        await asyncio.gather(task_a(), task_b())

        assert task_calls["a"] == ["a"]
        assert task_calls["b"] == ["b"]

    async def test_contextvar_default_not_shared(self) -> None:
        """Appending in one context must not affect a fresh context."""
        pending_dispatches.enqueue(lambda: None)

        calls: list[str] = []

        async def fresh_context() -> None:
            # A task spawned before any dispatch exists starts with no channel of its own.
            await pending_dispatches.flush()
            pending_dispatches.enqueue(lambda: calls.append("fresh"))
            await pending_dispatches.flush()

        task = asyncio.ensure_future(fresh_context())
        await task
        assert calls == ["fresh"]

    # ---------------------------------------------------------------------------
    # A2 — inside an execution the executor owns the channel
    # ---------------------------------------------------------------------------

    async def test_flush_inside_an_execution_refuses_instead_of_doing_nothing(
        self,
        bound_channel: PostCommitChannel,
    ) -> None:
        calls: list[str] = []
        pending_dispatches.enqueue(lambda: calls.append("queued"))

        with pytest.raises(RuntimeError, match="UseCaseExecutor owns the post-commit channel"):
            await pending_dispatches.flush()

        await bound_channel.drain(committed=False)
        assert calls == ["queued"]

    async def test_clear_inside_an_execution_discards_the_bound_channel(
        self,
        bound_channel: PostCommitChannel,
    ) -> None:
        calls: list[str] = []
        pending_dispatches.enqueue(lambda: calls.append("must-not-run"))

        pending_dispatches.clear()

        await bound_channel.drain(committed=False)
        assert calls == []

    async def test_flush_outside_an_execution_reports_failures_as_not_committed(self) -> None:
        """A1: no unit of work was involved, so the caller may retry the whole operation."""

        def _fail() -> None:
            raise ConnectionError("broker down")

        pending_dispatches.enqueue(_fail)

        with pytest.raises(PostCommitError) as info:
            await pending_dispatches.flush()

        assert info.value.committed is False
