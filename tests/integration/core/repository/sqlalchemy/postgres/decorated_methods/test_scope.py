"""Public decorated repository entry points on one-slot PostgreSQL pools."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from functools import partial
from inspect import signature
from typing import Any

import pytest

from loom.core.engine.compiler import UseCaseCompiler
from loom.core.engine.executor import UseCaseExecutor
from loom.core.errors import ForeignSessionError, ScopeOwnershipError, UndeclaredStoreWrite
from loom.core.stores.uow.alone import single_store
from loom.core.stores.uow.scope import current_scope
from tests.integration.support.scope_doubles import BusinessError, Run

from ._doubles import HELD, RETURNED, UNUSED, UNUSED_CONNECTION, ObservedStore, SinglePhase

pytestmark = pytest.mark.integration
Stores = tuple[ObservedStore, ObservedStore]


class TestDecoratedScope:
    @pytest.mark.parametrize(
        "boundary",
        ["alone", "in_unit_of_work", "in_use_case", "in_transaction"],
        ids=["standalone", "unit-of-work", "use-case", "transactional-service"],
    )
    async def test_writer_shares_one_session_and_adds_no_settlement_sql(
        self, stores: Stores, boundary: str
    ) -> None:
        primary, _ = stores
        invoke = getattr(primary, boundary)

        outer, inner_write, inner_read = await invoke(
            partial(primary.repository.write, primary.sibling)
        )

        assert (
            primary.usage(),
            list(primary.probe.closed),
            outer is inner_write is inner_read,
            list(primary.probe.verbs),
            await primary.repository.count(),
        ) == (RETURNED, [outer], True, ["INSERT"] * 5 + ["COMMIT"], 5)

    async def test_declared_store_uses_already_open_session(self, stores: Stores) -> None:
        primary, _ = stores

        async def write_in_use_case() -> tuple[bool, int]:
            existing = primary.session_manager.active_session
            before = len(primary.probe.sessions)
            received = await primary.repository.write_one(42)
            return received is existing, len(primary.probe.sessions) - before

        assert (
            await primary.in_use_case(write_in_use_case),
            primary.usage(),
            await primary.repository.exists(42),
        ) == ((True, 0), RETURNED, True)

    async def test_reader_shares_and_closes_one_session(self, stores: Stores) -> None:
        primary, _ = stores

        outer, inner, count = await primary.repository.read()

        assert (outer is inner, count, primary.usage(), primary.probe.closed) == (
            True,
            0,
            RETURNED,
            [outer],
        )

    async def test_reader_discards_pending_orm_changes_without_flushing(
        self, stores: Stores
    ) -> None:
        primary, _ = stores

        await primary.repository.add_pending()

        assert (
            primary.usage(),
            list(primary.probe.verbs),
            await primary.repository.count(),
        ) == (UNUSED_CONNECTION, [], 0)

    @pytest.mark.parametrize(
        ("boundary", "committed"),
        [("alone", False), ("in_unit_of_work", True), ("in_read", False)],
        ids=["owned-reader", "joined-to-writer", "joined-to-reader"],
    )
    async def test_sql_sent_by_a_reader_follows_its_session_owner(
        self, stores: Stores, boundary: str, committed: bool
    ) -> None:
        primary, _ = stores

        await getattr(primary, boundary)(primary.repository.insert_from_read)

        assert (primary.usage(), await primary.repository.exists(1)) == (RETURNED, committed)

    async def test_cross_store_reader_holds_one_session_in_the_original_scope(
        self, stores: Stores
    ) -> None:
        primary, secondary = stores
        row_id = 42
        async with primary.unit_of_work() as unit:
            await primary.repository.write_one(row_id)
            scope = current_scope()

            (
                read_scope,
                read_primary,
                read_secondary,
                count_secondary,
                visible_primary,
            ) = await secondary.repository.read_other(primary.repository, row_id)

            assert (
                read_scope is scope is current_scope(),
                read_primary is unit.session is primary.session_manager.active_session,
                read_secondary is secondary.probe.closed[0],
                count_secondary,
                visible_primary,
                primary.usage(),
                secondary.usage(),
            ) == (True, True, True, 0, True, HELD, RETURNED)

        assert await primary.repository.exists(row_id)

    async def test_undeclared_writer_is_refused_before_constructing_its_session(
        self, stores: Stores
    ) -> None:
        primary, secondary = stores
        async with primary.unit_of_work():
            with pytest.raises(UndeclaredStoreWrite, match="refused"):
                await secondary.repository.write_one(42)

        assert secondary.usage() == UNUSED

    async def test_reader_cannot_displace_existing_single_phase_participant(
        self, stores: Stores
    ) -> None:
        _, secondary = stores
        store = secondary.session_manager.store
        existing = SinglePhase()

        async with single_store(store, existing) as scope:
            participant = scope.participants[store]
            with pytest.raises(ForeignSessionError, match="secondary"):
                await secondary.repository.read_session()
            assert scope.participants[store] is participant

        assert (existing.committed, secondary.usage()) == (True, UNUSED_CONNECTION)

    @pytest.mark.parametrize(
        ("boundary", "last_statement"),
        [("in_unit_of_work", "COMMIT"), ("in_read", "SELECT")],
        ids=["writer-parent", "reader-parent"],
    )
    async def test_child_read_cannot_hide_its_parents_session(
        self, stores: Stores, boundary: str, last_statement: str
    ) -> None:
        primary, secondary = stores

        async def parent() -> None:
            await primary.repository.count()
            with pytest.raises(ScopeOwnershipError, match="task other than"):
                await asyncio.create_task(secondary.repository.child_bridge(primary.repository))
            with pytest.raises(ScopeOwnershipError, match="task other than"):
                await asyncio.create_task(primary.repository.count())
            await asyncio.create_task(secondary.repository.read())

        await getattr(primary, boundary)(parent)

        assert (primary.usage(), secondary.usage(), primary.probe.verbs[-1]) == (
            RETURNED,
            (2, 2, 0),
            last_statement,
        )

    async def test_child_read_only_use_case_cannot_check_out_its_parents_store(
        self, stores: Stores
    ) -> None:
        primary, secondary = stores
        executor = UseCaseExecutor(UseCaseCompiler())

        async def parent() -> None:
            await asyncio.create_task(
                executor.execute(Run(secondary.repository.read), read_only=True)
            )
            with pytest.raises(ScopeOwnershipError, match="task other than"):
                await asyncio.create_task(
                    executor.execute(Run(primary.repository.read), read_only=True)
                )

        await primary.in_read(parent)

        assert (primary.usage(), secondary.usage()) == (RETURNED, RETURNED)

    async def test_decorated_writer_cannot_fan_out_to_the_enlisted_store(
        self, stores: Stores
    ) -> None:
        primary, _ = stores

        async def child_write() -> None:
            await asyncio.gather(primary.repository.write_one(42))

        with pytest.raises(ScopeOwnershipError, match="task other than"):
            await primary.repository.during_write(child_write)

        assert (primary.usage(), await primary.repository.exists(42)) == (RETURNED, False)

    @pytest.mark.parametrize("stores", [30], indirect=True, ids=["wait-for-pool"])
    async def test_concurrent_standalone_writers_return_the_only_connection(
        self, stores: Stores
    ) -> None:
        primary, _ = stores

        await asyncio.gather(*(primary.repository.write_one(index) for index in range(8)))

        assert (primary.usage(), primary.probe.peak, await primary.repository.count()) == (
            (8, 8, 0),
            1,
            8,
        )


class TestReadCleanup:
    @pytest.mark.parametrize(
        "cancel_read", ["row-lock", "close"], indirect=True, ids=["row-lock", "close"]
    )
    async def test_cancelled_read_releases_its_session(
        self,
        stores: Stores,
        cancel_read: tuple[Callable[[], Awaitable[object]], Callable[[], Awaitable[object]]],
    ) -> None:
        read, ready = cancel_read
        primary, secondary = stores
        probe = secondary.probe
        owner = asyncio.current_task()
        assert owner is not None

        async with primary.unit_of_work():
            scope = current_scope()

            async def interrupt() -> None:
                async with asyncio.timeout(4):
                    await ready()
                owner.cancel()
                probe.allow_close.set()

            async with asyncio.TaskGroup() as tasks:
                tasks.create_task(interrupt())
                with pytest.raises(asyncio.CancelledError):
                    await read()

            assert scope is not None
            assert (
                current_scope() is scope,
                secondary.session_manager.store in scope.participants,
                secondary.usage(),
                probe.sessions == probe.closed,
            ) == (True, False, RETURNED, True)
            await secondary.repository.count()

    @pytest.mark.usefixtures("close_timeout")
    async def test_close_timeout_preserves_the_body_error_and_restores_scope(
        self, stores: Stores
    ) -> None:
        primary, secondary = stores
        async with primary.unit_of_work():
            scope = current_scope()
            with pytest.raises(BusinessError, match="read failed") as error:
                await secondary.repository.fail()

            assert scope is not None
            assert (
                error.value.__notes__,
                current_scope() is scope,
                secondary.session_manager.store in scope.participants,
                secondary.usage(),
            ) == (
                ["Closing the SQLAlchemy session failed: TimeoutError('driver timed out')"],
                True,
                False,
                RETURNED,
            )


class TestDecoratedSignature:
    @pytest.mark.parametrize(
        ("name", "arguments", "keywords", "parameters", "result"),
        [
            ("fixed", (7,), {"flag": True}, ("order_id", "flag"), (7, True)),
            ("variadic", (7, 8), {"flag": True}, ("ids", "options"), ((7, 8), {"flag": True})),
            ("positional", (), {"flag": True}, ("options",), {"flag": True}),
            ("star", (7, 8), {}, ("args",), [7, 8]),
        ],
        ids=["fixed", "variadic", "positional-only", "pure-star"],
    )
    async def test_public_signature_matches_calls_and_rejects_an_explicit_session(
        self,
        stores: Stores,
        name: str,
        arguments: tuple[int, ...],
        keywords: dict[str, bool],
        parameters: tuple[str, ...],
        result: Any,
    ) -> None:
        primary, _ = stores
        method = getattr(primary.repository, name)

        with pytest.raises(TypeError, match="^unexpected keyword argument 'session'$"):
            await method(*arguments, **keywords, session=None)

        advertised = signature(method)
        bound = advertised.bind(*arguments, **keywords)
        assert (
            primary.usage(),
            tuple(advertised.parameters),
            await method(*bound.args, **bound.kwargs),
            primary.usage(),
        ) == (UNUSED, parameters, result, RETURNED)
