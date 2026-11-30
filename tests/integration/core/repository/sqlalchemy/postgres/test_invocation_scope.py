"""The executor's invocation scope against a real Postgres (ADR 0008, T045a).

Every write goes through the session the scope's unit of work publishes, and
every check reads from a separate connection: what is asserted is what
another client of the database sees.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, create_async_engine
from sqlalchemy.pool import NullPool

from loom.core.engine.compiler import UseCaseCompiler
from loom.core.engine.executor import UseCaseExecutor
from loom.core.errors import Conflict, ScopeOwnershipError
from loom.core.model.redaction import Dsn
from loom.core.stores.catalog import DEFAULT_STORE
from loom.core.stores.database import DatabaseConfig
from loom.core.stores.uow.coordinator import OrderedCommits, Uncertain
from loom.core.stores.uow.scope import Frame, current_scope, invocation
from loom.stores.sqlalchemy.session_manager import SessionManager
from loom.stores.sqlalchemy.uow import SQLAlchemyUnitOfWorkFactory
from tests.integration.support.scope_doubles import BusinessError, Run


@pytest.fixture
async def table(pg_admin_uri: str) -> AsyncIterator[str]:
    name = f"loom_it_scope_{uuid4().hex[:12]}"
    engine = create_async_engine(pg_admin_uri, poolclass=NullPool)
    async with engine.begin() as conn:
        await conn.execute(
            text(
                f"CREATE TABLE {name}"
                " (id int PRIMARY KEY DEFERRABLE INITIALLY DEFERRED, payload text)"
            )
        )
    try:
        yield name
    finally:
        async with engine.begin() as conn:
            await conn.execute(text(f"DROP TABLE IF EXISTS {name}"))
        await engine.dispose()


@pytest.fixture
async def manager(pg_admin_uri: str) -> AsyncIterator[SessionManager]:
    session_manager = SessionManager(
        DatabaseConfig(url=Dsn(pg_admin_uri)),
        pool_size=2,
        max_overflow=0,
        pool_timeout=5,
        pool_recycle=None,
        store=DEFAULT_STORE,
    )
    try:
        yield session_manager
    finally:
        await session_manager.close()


@pytest.fixture
async def observer(pg_admin_uri: str) -> AsyncIterator[AsyncEngine]:
    """A separate engine: it sees only what was committed."""
    engine = create_async_engine(pg_admin_uri, poolclass=NullPool)
    try:
        yield engine
    finally:
        await engine.dispose()


def _executor(manager: SessionManager) -> UseCaseExecutor:
    return UseCaseExecutor(
        UseCaseCompiler(),
        coordinator=OrderedCommits({DEFAULT_STORE: SQLAlchemyUnitOfWorkFactory(manager)}),
    )


async def _insert(manager: SessionManager, table: str, row_id: int) -> None:
    session = manager.active_session
    assert session is not None
    await session.execute(
        text(f"INSERT INTO {table} (id, payload) VALUES (:id, 'p')"), {"id": row_id}
    )


async def _visible_ids(manager: SessionManager, table: str) -> list[int]:
    """Read as a repository does: in the store's participant session, or in one of its own."""
    session = manager.active_session
    if session is not None:
        return await _ids(session, table)
    async with manager.session() as own:
        return await _ids(own, table)


async def _ids(session: AsyncSession, table: str) -> list[int]:
    rows = await session.execute(text(f"SELECT id FROM {table} ORDER BY id"))
    return [row[0] for row in rows]


async def _committed_ids(observer: AsyncEngine, table: str) -> list[int]:
    async with observer.connect() as conn:
        rows = await conn.execute(text(f"SELECT id FROM {table} ORDER BY id"))
        return [row[0] for row in rows]


async def _terminate_own_backend(manager: SessionManager, observer: AsyncEngine) -> None:
    session = manager.active_session
    assert session is not None
    pid = (await session.execute(text("SELECT pg_backend_pid()"))).scalar_one()
    async with observer.connect() as conn:
        await conn.execute(text("SELECT pg_terminate_backend(:pid)"), {"pid": pid})


class TestInvocationScope:
    async def test_a_clean_execution_commits_its_write(
        self, manager: SessionManager, table: str, observer: AsyncEngine
    ) -> None:
        async def body() -> None:
            await _insert(manager, table, 1)

        await _executor(manager).execute(Run(body))

        assert await _committed_ids(observer, table) == [1]

    async def test_a_failure_after_writing_persists_nothing(
        self, manager: SessionManager, table: str, observer: AsyncEngine
    ) -> None:
        async def body() -> None:
            await _insert(manager, table, 1)
            raise BusinessError

        executor = _executor(manager)
        use_case = Run(body)

        with pytest.raises(BusinessError):
            await executor.execute(use_case)

        assert await _committed_ids(observer, table) == []

    async def test_a_nested_execution_does_not_commit(
        self, manager: SessionManager, table: str, observer: AsyncEngine
    ) -> None:
        executor = _executor(manager)
        seen_after_nested: list[list[int]] = []

        async def nested() -> None:
            await _insert(manager, table, 1)

        async def outer() -> None:
            await executor.execute(Run(nested))
            seen_after_nested.append(await _committed_ids(observer, table))

        await executor.execute(Run(outer))

        assert seen_after_nested == [[]]

    async def test_a_failure_after_a_nested_write_persists_nothing(
        self, manager: SessionManager, table: str, observer: AsyncEngine
    ) -> None:
        executor = _executor(manager)

        async def nested() -> None:
            await _insert(manager, table, 1)

        async def outer() -> None:
            await executor.execute(Run(nested))
            raise BusinessError

        use_case = Run(outer)

        with pytest.raises(BusinessError):
            await executor.execute(use_case)

        assert await _committed_ids(observer, table) == []

    async def test_a_key_refused_at_commit_raises_conflict_naming_it_and_persists_nothing(
        self, manager: SessionManager, table: str, observer: AsyncEngine
    ) -> None:
        executor = _executor(manager)

        async def first() -> None:
            await _insert(manager, table, 1)

        async def duplicate() -> None:
            await _insert(manager, table, 2)
            await _insert(manager, table, 1)  # the deferred key fails only at COMMIT

        await executor.execute(Run(first))
        use_case = Run(duplicate)

        with pytest.raises(Conflict) as raised:
            await executor.execute(use_case)

        committed = await _committed_ids(observer, table)
        assert raised.value.message == f"A record with these values already exists ({table}_pkey)."
        assert committed == [1]

    async def test_a_connection_lost_before_commit_leaves_the_store_uncertain(
        self, manager: SessionManager, table: str, observer: AsyncEngine
    ) -> None:
        coordinator = OrderedCommits({DEFAULT_STORE: SQLAlchemyUnitOfWorkFactory(manager)})
        async with invocation(coordinator) as scope:
            async with scope.frame(Frame(DEFAULT_STORE)):
                await _insert(manager, table, 1)
                await _terminate_own_backend(manager, observer)
            outcome = await coordinator.finish(scope, None)

        [store] = outcome.stores
        assert isinstance(store, Uncertain)
        assert isinstance(store.cause, DBAPIError)
        assert manager.engine.pool.checkedout() == 0  # type: ignore[attr-defined]
        assert await _committed_ids(observer, table) == []

    async def test_a_gather_child_running_a_nested_execution_writes_nothing(
        self, manager: SessionManager, table: str, observer: AsyncEngine
    ) -> None:
        executor = _executor(manager)

        async def nested() -> None:
            await _insert(manager, table, 2)

        async def outer() -> None:
            await _insert(manager, table, 1)
            await asyncio.gather(executor.execute(Run(nested)))

        use_case = Run(outer)

        with pytest.raises(ScopeOwnershipError):
            await executor.execute(use_case)

        assert await _committed_ids(observer, table) == []

    async def test_a_gather_child_running_a_read_only_execution_reads_per_call(
        self, manager: SessionManager, table: str
    ) -> None:
        """T073: the child joins no session of the parent, so it never sees the uncommitted row."""
        executor = _executor(manager)
        seen: list[list[int]] = []

        async def read() -> None:
            seen.append(await _visible_ids(manager, table))

        async def outer() -> None:
            await _insert(manager, table, 1)
            await asyncio.gather(executor.execute(Run(read), read_only=True))

        await executor.execute(Run(outer))

        assert seen == [[]]

    async def test_a_read_only_execution_in_the_owner_task_sees_the_uncommitted_write(
        self, manager: SessionManager, table: str
    ) -> None:
        executor = _executor(manager)
        seen: list[list[int]] = []

        async def read() -> None:
            seen.append(await _visible_ids(manager, table))

        async def outer() -> None:
            await _insert(manager, table, 1)
            await executor.execute(Run(read), read_only=True)

        await executor.execute(Run(outer))

        assert seen == [[1]]

    async def test_a_gather_child_reading_the_enlisted_store_is_refused(
        self, manager: SessionManager, table: str, observer: AsyncEngine
    ) -> None:
        async def outer() -> None:
            await _insert(manager, table, 1)
            await asyncio.gather(_visible_ids(manager, table))

        use_case = Run(outer)
        executor = _executor(manager)

        with pytest.raises(ScopeOwnershipError):
            await executor.execute(use_case)

        assert await _committed_ids(observer, table) == []

    async def test_a_hundred_invocations_return_every_connection_and_reset_the_context(
        self, manager: SessionManager, table: str, observer: AsyncEngine
    ) -> None:
        executor = _executor(manager)
        clean: list[bool] = []

        async def invoke(index: int) -> None:
            async def body() -> None:
                await _insert(manager, table, index)
                if index % 3 == 1:
                    raise BusinessError
                if index % 3 == 2:
                    await asyncio.Event().wait()

            try:
                await executor.execute(Run(body))
            except BusinessError:
                pass
            finally:
                clean.append(_context_is_clean())

        for index in range(100):
            task = asyncio.create_task(invoke(index))
            if index % 3 == 2:
                while manager.engine.pool.checkedout() == 0:  # type: ignore[attr-defined]
                    await asyncio.sleep(0.001)
                await asyncio.sleep(0.01)
                task.cancel()
            await asyncio.gather(task, return_exceptions=True)

        assert manager.engine.pool.checkedout() == 0  # type: ignore[attr-defined]
        assert clean == [True] * 100
        assert await _committed_ids(observer, table) == list(range(0, 100, 3))


def _context_is_clean() -> bool:
    return current_scope() is None
