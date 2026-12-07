"""Repositories and observations for the decorated session contract."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from typing import Any, ClassVar, TypeVar, cast

from sqlalchemy import Table, select, text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession
from sqlalchemy.pool import AsyncAdaptedQueuePool

from loom.core.engine.compiler import UseCaseCompiler
from loom.core.engine.executor import UseCaseExecutor
from loom.core.model import BaseModel, ColumnField
from loom.core.stores.uow.coordinator import OrderedCommits
from loom.core.stores.uow.scope import InvocationScope, current_scope
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository, with_session_scope
from loom.stores.sqlalchemy.schema import get_compiled
from loom.stores.sqlalchemy.session_manager import SessionManager
from loom.stores.sqlalchemy.transactional import transactional
from loom.stores.sqlalchemy.uow import SQLAlchemyUnitOfWork, SQLAlchemyUnitOfWorkFactory
from tests.integration.core.repository.sqlalchemy.postgres._doubles import SessionProbe
from tests.integration.support.scope_doubles import BusinessError, Run

SELECT_ONE = text("SELECT 1")
T = TypeVar("T")


class Order(BaseModel):
    __tablename__ = "loom_it_decorator_orders"

    id: int = ColumnField(primary_key=True)
    label: str = ColumnField()


class Orders(SQLAlchemyRepository[Order, int]):
    @property
    def table(self) -> Table:
        metadata = self.session_manager.metadata
        return metadata.tables[f"{metadata.schema}.{Order.__tablename__}"]

    @with_session_scope(write=True)
    async def write(
        self, session: AsyncSession, sibling: Orders
    ) -> tuple[AsyncSession, AsyncSession, AsyncSession]:
        await session.execute(self.table.insert().values(id=1, label="raw"))
        session.add(self.create_object({"id": 5, "label": "explicit flush"}))
        await session.flush()
        await super().create({"id": 2, "label": "inherited"})
        await sibling.create({"id": 3, "label": "sibling"})
        return session, await sibling.write_one(4), await self.read_session()

    @with_session_scope(write=True)
    async def write_one(self, session: AsyncSession, order_id: int) -> AsyncSession:
        await super().create({"id": order_id, "label": "decorated"})
        return session

    @with_session_scope(write=False)
    async def read_session(self, session: AsyncSession) -> AsyncSession:
        return session

    @with_session_scope(write=False)
    async def read(self, session: AsyncSession) -> tuple[AsyncSession, AsyncSession, int]:
        await session.execute(SELECT_ONE)
        return session, await self.read_session(), await self.count()

    @with_session_scope(write=False)
    async def add_pending(self, session: AsyncSession) -> None:
        model = get_compiled(self.model, metadata=self.session_manager.metadata)
        assert model is not None
        session.add_all((model(id=1, label=None), model(id=2, label="pending")))

    @with_session_scope(write=False)
    async def insert_from_read(self, session: AsyncSession) -> None:
        await session.execute(self.table.insert().values(id=1, label="raw read write"))

    @with_session_scope(write=False)
    async def read_other(
        self, session: AsyncSession, other: Orders, order_id: int
    ) -> tuple[InvocationScope | None, AsyncSession | None, AsyncSession | None, int, bool]:
        await session.execute(SELECT_ONE)
        return (
            current_scope(),
            other.session_manager.active_session,
            self.session_manager.active_session,
            await self.count(),
            await other.exists(order_id),
        )

    @with_session_scope(write=False)
    async def child_bridge(self, session: AsyncSession, other: Orders) -> int:
        await session.execute(SELECT_ONE)
        return await other.count()

    @with_session_scope(write=False)
    async def during_read(self, session: AsyncSession, action: Callable[[], Awaitable[T]]) -> T:
        await session.execute(SELECT_ONE)
        return await action()

    @with_session_scope(write=True)
    async def during_write(self, session: AsyncSession, action: Callable[[], Awaitable[T]]) -> T:
        await session.execute(SELECT_ONE)
        return await action()

    @with_session_scope(write=False)
    async def lock_row(self, session: AsyncSession) -> None:
        await session.execute(select(self.table.c.id).where(self.table.c.id == 1).with_for_update())

    @with_session_scope(write=False)
    async def fail(self, session: AsyncSession) -> None:
        await session.execute(SELECT_ONE)
        raise BusinessError("read failed")

    @with_session_scope(write=False)
    async def fixed(self, session: AsyncSession, order_id: int, *, flag: bool = False) -> Any:
        await session.execute(SELECT_ONE)
        return order_id, flag

    @with_session_scope(write=False)
    async def variadic(self, session: AsyncSession, *ids: int, **options: bool) -> Any:
        await session.execute(SELECT_ONE)
        return ids, options

    @with_session_scope(write=False)
    async def positional(self, session: AsyncSession, /, **options: bool) -> Any:
        await session.execute(SELECT_ONE)
        return options

    @with_session_scope(write=False)
    async def star(self, *args: Any) -> Any:
        session, *ids = args
        await session.execute(SELECT_ONE)
        return ids


class StoreProbe(SessionProbe):
    def __init__(self) -> None:
        super().__init__()
        self.statements: list[str] = []

    def statement(self, connection: Any, cursor: Any, sql: str, *args: Any) -> None:
        self.statements.append(sql.split(maxsplit=1)[0].upper())

    def commit(self, connection: Any) -> None:
        self.statements.append("COMMIT")


class ObservedStore:
    def __init__(self, repository: Orders, sibling: Orders, probe: StoreProbe) -> None:
        self.repository = repository
        self.sibling = sibling
        self.probe = probe

    def usage(self) -> tuple[int, int, int]:
        pool = cast(AsyncAdaptedQueuePool, self.repository.session_manager.engine.pool)
        return len(self.probe.sessions), self.probe.checkouts, pool.checkedout()

    def unit_of_work(self) -> SQLAlchemyUnitOfWork:
        return SQLAlchemyUnitOfWork(self.repository.session_manager)

    @property
    def session_manager(self) -> SessionManager:
        return self.repository.session_manager

    @transactional
    async def in_transaction(self, action: Callable[[], Awaitable[T]]) -> T:
        return await action()

    async def in_unit_of_work(self, action: Callable[[], Awaitable[T]]) -> T:
        async with self.unit_of_work():
            return await action()

    async def in_use_case(self, action: Callable[[], Awaitable[T]]) -> T:
        manager = self.repository.session_manager
        coordinator = OrderedCommits({manager.store: SQLAlchemyUnitOfWorkFactory(manager)})
        return await UseCaseExecutor(UseCaseCompiler(), coordinator=coordinator).execute(
            Run(action)
        )

    async def in_read(self, action: Callable[[], Awaitable[T]]) -> T:
        return await self.repository.during_read(action)

    async def alone(self, action: Callable[[], Awaitable[T]]) -> T:
        return await action()


class SinglePhase:
    """A port double whose unit of work owns no physical session."""

    is_transactional: ClassVar[bool] = False

    def __init__(self) -> None:
        self.committed = False

    def create(self) -> SinglePhase:
        return self

    async def begin(self) -> None:
        pass

    async def commit(self) -> None:
        self.committed = True

    async def rollback(self) -> None:
        pass

    async def __aenter__(self) -> SinglePhase:
        await self.begin()
        return self

    async def __aexit__(self, error_type: type[BaseException] | None, *rest: Any) -> None:
        if error_type is None:
            await self.commit()
        else:
            await self.rollback()


class RowLock:
    """An independent connection observes when another transaction waits for its row."""

    def __init__(self, connection: AsyncConnection) -> None:
        self.connection = connection

    async def wait_for_reader(self) -> None:
        blocked = text(
            "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE NOT granted "
            "AND pg_backend_pid() = ANY(pg_blocking_pids(pid)))"
        )
        while not await self.connection.scalar(blocked):
            await asyncio.sleep(0.01)
