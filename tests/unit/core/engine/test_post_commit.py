"""Tests for the post-commit channel (spec 005, design D1)."""

from __future__ import annotations

import asyncio

import pytest

from loom.core.engine.post_commit import PostCommitChannel
from loom.core.errors import CodedError, PostCommitError


class TestPostCommitChannel:
    def test_log_never_ran_reports_a_skipped_action(self, caplog: pytest.LogCaptureFixture) -> None:
        PostCommitChannel.log_never_ran(lambda: pytest.fail("Action ran"))

        assert caplog.messages == ["loom.engine.post_commit_shielded_action_never_ran"]

    @pytest.mark.parametrize(("committed", "is_retryable"), [(True, False), (False, True)])
    def test_a_post_commit_error_is_retryable_only_without_a_commit(
        self, committed: bool, is_retryable: bool
    ) -> None:
        error = PostCommitError(committed=committed, failures=(ConnectionError("broker down"),))

        assert error.is_retryable is is_retryable

    async def test_drain_awaits_sync_returning_awaitable_and_async_callables(self) -> None:
        calls: list[str] = []

        async def _async_action() -> None:
            await asyncio.sleep(0)
            calls.append("async")

        def _sync_returning_awaitable() -> asyncio.Future[None]:
            loop = asyncio.get_running_loop()
            future: asyncio.Future[None] = loop.create_future()
            loop.call_soon(lambda: (calls.append("future"), future.set_result(None)))
            return future

        channel = PostCommitChannel()
        channel.enqueue(_async_action)
        channel.enqueue(_sync_returning_awaitable)
        channel.enqueue(lambda: calls.append("sync"))

        await channel.drain(committed=True)
        await channel.drain(committed=True)

        assert calls == ["async", "future", "sync"]

    @pytest.mark.parametrize("committed", [True, False], ids=["committed", "uncommitted"])
    async def test_drain_continues_then_reports_all_failures(self, committed: bool) -> None:
        calls: list[str] = []
        first = RuntimeError("first")
        second = ValueError("second")

        def _fail(exc: Exception) -> None:
            raise exc

        channel = PostCommitChannel()
        channel.enqueue(lambda: _fail(first))
        channel.enqueue(lambda: calls.append("middle"))
        channel.enqueue(lambda: _fail(second))
        channel.enqueue(lambda: calls.append("last"))

        with pytest.raises(PostCommitError) as info:
            await channel.drain(committed=committed)

        assert calls == ["middle", "last"]
        assert info.value.committed is committed
        assert info.value.failures == (first, second)
        assert isinstance(info.value, CodedError)
        assert info.value.code == "post_commit_failure"

    async def test_the_owner_unbinds_before_draining_so_actions_see_no_channel(self) -> None:
        """A6: unbinding is the owner's job, and the only mechanism."""
        seen: list[PostCommitChannel | None] = []
        channel = PostCommitChannel()
        token = PostCommitChannel.bind_channel(channel)
        channel.enqueue(lambda: seen.append(PostCommitChannel.active_channel()))
        assert PostCommitChannel.active_channel() is channel

        PostCommitChannel.reset_channel(token)
        await channel.drain(committed=True)

        assert seen == [None]
        assert PostCommitChannel.active_channel() is None

    async def test_nested_drain_from_an_action_does_not_recurse(self) -> None:
        calls: list[str] = []
        channel = PostCommitChannel()

        async def _drain_again() -> None:
            calls.append("outer")
            await channel.drain(committed=True)

        channel.enqueue(_drain_again)
        channel.enqueue(lambda: calls.append("second"))

        await channel.drain(committed=True)

        assert calls == ["outer", "second"]

    def test_bind_and_reset_restore_previous_channel(self) -> None:
        outer = PostCommitChannel()
        inner = PostCommitChannel()
        outer_token = PostCommitChannel.bind_channel(outer)
        inner_token = PostCommitChannel.bind_channel(inner)

        assert PostCommitChannel.active_channel() is inner
        PostCommitChannel.reset_channel(inner_token)
        assert PostCommitChannel.active_channel() is outer
        PostCommitChannel.reset_channel(outer_token)
        assert PostCommitChannel.active_channel() is None

    @pytest.mark.parametrize(("requeue", "after"), [(True, ["after"]), (False, [])])
    async def test_cancellation_propagates_and_requeues_only_for_a_later_drain(
        self, requeue: bool, after: list[str]
    ) -> None:
        calls: list[str] = []
        channel = PostCommitChannel(requeue_on_cancel=requeue)

        def _cancel() -> None:
            raise asyncio.CancelledError()

        channel.enqueue(_cancel)
        channel.enqueue(lambda: calls.append("after"))

        with pytest.raises(asyncio.CancelledError):
            await channel.drain(committed=True)
        assert calls == []

        await channel.drain(committed=True)
        assert calls == after


class TestEnqueuePriority:
    """F2: a cache invalidation must precede the job dispatches it might invalidate."""

    async def test_lanes_run_in_priority_publish_plain_order(self) -> None:
        calls: list[str] = []
        channel = PostCommitChannel()
        channel.enqueue(lambda: calls.append("dispatch"))
        channel.enqueue_publish(lambda: calls.append("publish"))
        channel.enqueue_priority(lambda: calls.append("first_bump"))
        channel.enqueue_priority(lambda: calls.append("second_bump"))

        await channel.drain(committed=True)

        assert calls == ["first_bump", "second_bump", "publish", "dispatch"]

    async def test_discard_drops_priority_actions_too(self) -> None:
        calls: list[str] = []
        channel = PostCommitChannel()
        channel.enqueue_priority(lambda: calls.append("bump"))
        channel.enqueue(lambda: calls.append("dispatch"))

        channel.discard()
        await channel.drain(committed=True)

        assert calls == []
