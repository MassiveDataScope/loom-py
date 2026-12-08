"""Invocation-scope settlement and ownership on PostgreSQL (ADR 0008, T045a)."""

from __future__ import annotations

import asyncio

import pytest
from sqlalchemy.exc import DBAPIError

from loom.core.errors import Conflict, ScopeOwnershipError
from loom.core.stores.catalog import DEFAULT_STORE
from loom.core.stores.uow.coordinator import Uncertain
from loom.core.stores.uow.scope import Frame, InvocationScope, current_scope
from loom.testing import make
from tests.integration.support.scope_doubles import BusinessError, Run

from ._doubles import InvocationTable


class TestInvocationScope:
    async def test_a_clean_execution_commits_its_write(
        self, invocation_table: InvocationTable
    ) -> None:
        async def body() -> None:
            await invocation_table.insert(1)

        await invocation_table.executor.execute(Run(body))

        assert await invocation_table.committed_ids() == [1]

    async def test_a_failure_after_writing_persists_nothing(
        self, invocation_table: InvocationTable
    ) -> None:
        async def body() -> None:
            await invocation_table.insert(1)
            raise BusinessError

        with pytest.raises(BusinessError):
            await invocation_table.executor.execute(Run(body))

        assert await invocation_table.committed_ids() == []

    async def test_a_nested_execution_does_not_commit(
        self, invocation_table: InvocationTable
    ) -> None:
        seen_after_nested: list[list[int]] = []

        async def nested() -> None:
            await invocation_table.insert(1)

        async def outer() -> None:
            await invocation_table.executor.execute(Run(nested))
            seen_after_nested.append(await invocation_table.committed_ids())

        await invocation_table.executor.execute(Run(outer))

        assert seen_after_nested == [[]]

    async def test_a_failure_after_a_nested_write_persists_nothing(
        self, invocation_table: InvocationTable
    ) -> None:
        async def nested() -> None:
            await invocation_table.insert(1)

        async def outer() -> None:
            await invocation_table.executor.execute(Run(nested))
            raise BusinessError

        with pytest.raises(BusinessError):
            await invocation_table.executor.execute(Run(outer))

        assert await invocation_table.committed_ids() == []

    async def test_a_key_refused_at_commit_raises_conflict_naming_it_and_persists_nothing(
        self, invocation_table: InvocationTable
    ) -> None:
        async def first() -> None:
            await invocation_table.insert(1)

        async def duplicate() -> None:
            await invocation_table.insert(2)
            await invocation_table.insert(1)

        await invocation_table.executor.execute(Run(first))

        with pytest.raises(Conflict) as raised:
            await invocation_table.executor.execute(Run(duplicate))

        committed = await invocation_table.committed_ids()
        assert (
            raised.value.message
            == f"A record with these values already exists ({invocation_table.name}_pkey)."
        )
        assert committed == [1]

    async def test_a_connection_lost_before_commit_leaves_the_store_uncertain(
        self, invocation_table: InvocationTable
    ) -> None:
        coordinator = invocation_table.coordinator()
        async with InvocationScope.open(coordinator) as scope:
            async with scope.frame(make(Frame, primary=DEFAULT_STORE)):
                await invocation_table.insert(1)
                await invocation_table.terminate_own_backend()
            outcome = await coordinator.finish(scope, None)

        [store] = outcome.stores
        assert isinstance(store, Uncertain)
        assert isinstance(store.cause, DBAPIError)
        assert invocation_table.checked_out() == 0
        assert await invocation_table.committed_ids() == []

    async def test_a_gather_child_running_a_nested_execution_writes_nothing(
        self, invocation_table: InvocationTable
    ) -> None:
        async def nested() -> None:
            await invocation_table.insert(2)

        async def outer() -> None:
            await invocation_table.insert(1)
            await asyncio.gather(invocation_table.executor.execute(Run(nested)))

        with pytest.raises(ScopeOwnershipError):
            await invocation_table.executor.execute(Run(outer))

        assert await invocation_table.committed_ids() == []

    async def test_a_gather_child_running_a_read_only_execution_cannot_read_the_enlisted_store(
        self, invocation_table: InvocationTable
    ) -> None:
        async def outer() -> None:
            await invocation_table.insert(1)
            await asyncio.gather(
                invocation_table.executor.execute(Run(invocation_table.visible_ids), read_only=True)
            )

        with pytest.raises(ScopeOwnershipError, match="task other than"):
            await invocation_table.executor.execute(Run(outer))

    async def test_a_read_only_execution_in_the_owner_task_sees_the_uncommitted_write(
        self, invocation_table: InvocationTable
    ) -> None:
        seen: list[list[int]] = []

        async def read() -> None:
            seen.append(await invocation_table.visible_ids())

        async def outer() -> None:
            await invocation_table.insert(1)
            await invocation_table.executor.execute(Run(read), read_only=True)

        await invocation_table.executor.execute(Run(outer))

        assert seen == [[1]]

    async def test_a_gather_child_reading_the_enlisted_store_is_refused(
        self, invocation_table: InvocationTable
    ) -> None:
        async def outer() -> None:
            await invocation_table.insert(1)
            await asyncio.gather(invocation_table.visible_ids())

        with pytest.raises(ScopeOwnershipError):
            await invocation_table.executor.execute(Run(outer))

        assert await invocation_table.committed_ids() == []

    async def test_a_hundred_invocations_return_every_connection_and_reset_the_context(
        self, invocation_table: InvocationTable
    ) -> None:
        clean: list[bool] = []

        async def invoke(index: int) -> None:
            async def body() -> None:
                await invocation_table.insert(index)
                if index % 3 == 1:
                    raise BusinessError
                if index % 3 == 2:
                    await asyncio.Event().wait()

            try:
                await invocation_table.executor.execute(Run(body))
            except BusinessError:
                pass
            finally:
                clean.append(current_scope() is None)

        for index in range(100):
            task = asyncio.create_task(invoke(index))
            if index % 3 == 2:
                while invocation_table.checked_out() == 0:
                    await asyncio.sleep(0.001)
                await asyncio.sleep(0.01)
                task.cancel()
            await asyncio.gather(task, return_exceptions=True)

        assert invocation_table.checked_out() == 0
        assert clean == [True] * 100
        assert await invocation_table.committed_ids() == list(range(0, 100, 3))
