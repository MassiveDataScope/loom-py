"""Repository methods and observations for the decorated session contract."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from contextlib import nullcontext
from typing import Any, ClassVar, NamedTuple, TypeVar, cast

import pytest
from sqlalchemy import Table, select, text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession

from loom.core.authz import ElevableScope
from loom.core.authz.elevation import ElevationFrame
from loom.core.cache import CachedRepository
from loom.core.cache.decorators import cache_query
from loom.core.engine.compiler import UseCaseCompiler
from loom.core.engine.executor import UseCaseExecutor
from loom.core.errors import Conflict
from loom.core.job import Job, JobHandle, JobService
from loom.core.job.policy import Countdown
from loom.core.job.timer import Step
from loom.core.model import (
    BaseModel,
    Cardinality,
    ColumnField,
    ProjectionField,
    RelationField,
    RowScoped,
    ScopedField,
    Text,
)
from loom.core.projection.loaders import ExistsLoader
from loom.core.stores.catalog import DEFAULT_STORE, StoreKey
from loom.core.stores.elevation import ScopedElevationSink
from loom.core.stores.repository.mutation import MutationEvent
from loom.core.stores.uow.coordinator import OrderedCommits
from loom.core.stores.uow.scope import Frame, InvocationScope
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository, with_session_scope
from loom.stores.sqlalchemy.schema import get_compiled
from loom.stores.sqlalchemy.session_manager import SessionManager
from loom.stores.sqlalchemy.transactional import transactional
from loom.stores.sqlalchemy.uow import SQLAlchemyUnitOfWork, SQLAlchemyUnitOfWorkFactory
from loom.testing import ManualTimer, make
from tests.integration.rls.conftest import DECISION, NotesPolicy
from tests.integration.support.scope_doubles import BusinessError, Run
from tests.unit.core.cache._doubles import CountingCacheStore

from .._doubles import SessionProbe, TracedResolver

SELECT_ONE = text("SELECT 1")
T = TypeVar("T")
Model = TypeVar("Model")
Id = TypeVar("Id")
Body = Callable[[], Awaitable[None]]
Budget = tuple[int, int, int]
UNUSED = (0, 0, 0)
RETURNED = (1, 1, 0)
HELD = (1, 1, 1)
UNUSED_CONNECTION = (1, 0, 0)


class DecoratedRepository(SQLAlchemyRepository[Model, Id]):
    @with_session_scope(write=False)
    async def during_read(self, session: AsyncSession, body: Callable[[], Awaitable[T]]) -> T:
        await session.execute(SELECT_ONE)
        return await body()

    @with_session_scope(write=True)
    async def during_write(self, session: AsyncSession, body: Callable[[], Awaitable[T]]) -> T:
        await session.execute(SELECT_ONE)
        return await body()


class DecoratedProbe(SessionProbe):
    """Record pool usage, statements and settlement at the SQLAlchemy boundary."""

    def __init__(self) -> None:
        super().__init__()
        self.statements: list[tuple[str, Any]] = []
        self.verbs: list[str] = []
        self.trace: list[str] = []
        self.lose_ack = False
        self.close_times_out = False

    def statement(
        self, connection: object, cursor: object, sql: str, binds: Any, *args: Any
    ) -> None:
        self.statements.append((sql, binds))
        verb = sql.split(maxsplit=1)[0].upper()
        self.verbs.append(verb)
        if verb in {"INSERT", "UPDATE", "DELETE"}:
            self.trace.append(verb)

    def commit(self, connection: object) -> None:
        self.verbs.append("COMMIT")
        self.trace.append("COMMIT")

    def count_selects(self) -> int:
        return self.verbs.count("SELECT")

    def budget(self) -> tuple[int, int]:
        return len(self.sessions), self.checkouts

    def usage(self) -> Budget:
        return len(self.sessions), self.checkouts, self.loans

    def instrument(self) -> type[AsyncSession]:
        observed = super().instrument()
        probe = self

        class FaultableSession(observed):  # type: ignore[valid-type, misc]
            async def close(self) -> None:
                await super().close()
                if probe.close_times_out:
                    raise TimeoutError("driver timed out")

            async def commit(self) -> None:
                await super().commit()
                if probe.lose_ack:
                    probe.trace.append("ack_lost")
                    raise OSError("Commit acknowledgement lost")

        return FaultableSession


class Order(BaseModel):
    __tablename__ = "loom_it_decorator_orders"

    id: int = ColumnField(primary_key=True)
    label: str = ColumnField()


class Orders(DecoratedRepository[Order, int]):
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
            InvocationScope.find_current(),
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


class ObservedStore:
    def __init__(self, repository: Orders, sibling: Orders, probe: DecoratedProbe) -> None:
        self.repository = repository
        self.sibling = sibling
        self.probe = probe

    def usage(self) -> tuple[int, int, int]:
        return self.probe.usage()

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


NEW_PARCEL = {"id": 1, "label": "packed"}
LATE_LABEL = "shipped"
REJECTED = "The shipment was rejected"


class Parcels(DecoratedRepository[Order, int]):
    @with_session_scope(write=False)
    async def try_super_create(self, session: AsyncSession) -> None:
        await session.execute(SELECT_ONE)
        await super().create(NEW_PARCEL)

    @with_session_scope(write=True)
    async def create_parcel(self, session: AsyncSession) -> None:
        await super().create(NEW_PARCEL)

    @with_session_scope(write=True)
    async def fail_flush(self, session: AsyncSession) -> None:
        session.add(self.create_object(NEW_PARCEL))
        await session.flush()

    @with_session_scope(write=True)
    async def cached_read_after_update(
        self, session: AsyncSession, cached: CachedRepository[Order, Any, Any, int]
    ) -> Order | None:
        await session.execute(SELECT_ONE)
        await cached.update(1, {"label": LATE_LABEL})
        return await cached.get_by_id(1)


class ObserveParcel(Job[tuple[str, str]]):
    def __init__(self, repository: Parcels, resolver: TracedResolver) -> None:
        self.repository = repository
        self.resolver = resolver

    async def execute(self, row_id: int) -> tuple[str, str]:
        row = await self.repository.get_by_id(row_id)
        assert row is not None
        tags = self.resolver.entity_tags(self.repository.entity_name, row_id)
        return row.label, await self.resolver.fingerprint(tags)


class DispatchTrace(ManualTimer):
    def __init__(self, probe: DecoratedProbe) -> None:
        super().__init__()
        self.probe = probe

    def schedule(self, delay: Countdown, step: Step, *, job: str, task_id: str) -> None:
        assert self.probe.loans == 0
        self.probe.trace.append("dispatch")
        super().schedule(delay, step, job=job, task_id=task_id)


class ParcelService:
    def __init__(
        self,
        repository: Parcels,
        cached: CachedRepository[Order, Any, Any, int],
        probe: DecoratedProbe,
    ) -> None:
        self.repository = repository
        self.session_manager = repository.session_manager
        self.cached = cached
        self.hooks: list[tuple[MutationEvent, ...]] = []
        self.probe = probe

    @transactional
    async def create_cached(self) -> None:
        scope = InvocationScope.find_current()
        assert scope is not None and scope.mutations is None
        await self.cached.create(NEW_PARCEL)

    @transactional
    async def create_decorated(self) -> None:
        await self.repository.create_parcel()
        scope = InvocationScope.find_current()
        assert scope is not None and scope.mutations is not None
        assert len(scope.mutations) == 1

    async def on_transaction_committed(self, events: tuple[MutationEvent, ...]) -> None:
        self.hooks.append(events)
        self.probe.trace.append("hook")


class Writes:
    def __init__(
        self,
        main: Parcels,
        audit: Parcels,
        service: ParcelService,
        executor: UseCaseExecutor,
        jobs: JobService,
        resolver: TracedResolver,
        timer: DispatchTrace,
        audit_probe: DecoratedProbe,
    ) -> None:
        self.main = main
        self.audit = audit
        self.service = service
        self.executor = executor
        self.jobs = jobs
        self.resolver = resolver
        self.timer = timer
        self.audit_probe = audit_probe
        self.probe = timer.probe
        self.handle: JobHandle[tuple[str, str]]
        self.sibling = Parcels(audit.session_manager, Order, cursor_codec=audit.cursor_codec)

    def budget(self) -> tuple[Budget, Budget]:
        return self.probe.usage(), self.audit_probe.usage()

    async def fingerprint(self) -> str:
        tags = self.resolver.entity_tags(self.main.entity_name, 1)
        return await self.resolver.fingerprint(tags)

    async def queue(self) -> None:
        self.handle = self.jobs.dispatch_after_commit(ObserveParcel, params={"row_id": 1})

    async def create_and_queue(self) -> None:
        await self.service.cached.create(NEW_PARCEL)
        await self.queue()
        assert "dispatch" not in self.probe.trace

    async def reject(self) -> None:
        await self.main.during_write(self.create_queue_and_reject)

    async def create_queue_and_reject(self) -> None:
        await self.create_and_queue()
        raise BusinessError(REJECTED)

    async def catch_rejection(self) -> None:
        with pytest.raises(BusinessError, match=REJECTED):
            await self.reject()

    async def catch_failed_flush(self) -> None:
        await self.main.during_write(self.create_and_queue)
        with pytest.raises(Conflict):
            await self.main.fail_flush()

    async def poison_participant(self) -> None:
        await self.main.during_write(self.create_and_queue)
        manager = self.main.session_manager
        scope = InvocationScope.find_current()
        assert scope is not None
        participant = scope.participant_for(manager.store, manager, write=False)
        assert participant is not None
        participant.poison(BusinessError(REJECTED))

    async def decorated_owner(self, body: Body) -> None:
        await self.main.during_write(body)

    async def uow_owner(self, body: Body) -> None:
        async with SQLAlchemyUnitOfWork(self.main.session_manager):
            await body()

    async def use_case_owner(self, body: Body) -> None:
        await self.executor.execute(Run(body))

    async def sibling_create(self) -> None:
        await self.sibling.create(NEW_PARCEL)

    async def main_create(self) -> None:
        await self.main.create(NEW_PARCEL)

    async def write_use_case(self) -> None:
        await self.use_case_owner(self.main_create)

    async def enter_uow(self) -> None:
        await self.uow_owner(self.main_create)

    async def enter_transaction(self) -> None:
        manager = self.main.session_manager
        async with InvocationScope.transaction(
            OrderedCommits.from_unit_of_work(manager.store, SQLAlchemyUnitOfWork(manager)),
            Frame(manager.store),
        ):
            await self.main_create()


AUDIT = StoreKey("audit")
ELEVATION_FLAG = "loom.scope.editor.any"
ELEVATION_STATE = text(
    "SELECT pg_backend_pid(), current_user, session_user, "
    f"coalesce(current_setting('{ELEVATION_FLAG}', true), '')"
)
ENTRY = {"id": 8, "label": "original"}


class EntryNote(BaseModel):
    __tablename__ = "decorator_entry_notes"
    id: int = ColumnField(primary_key=True)
    entry_id: int = ColumnField(foreign_key="decorator_entries.id")


class Entry(BaseModel):
    __tablename__ = "decorator_entries"
    id: int = ColumnField(primary_key=True)
    label: str = ColumnField()
    notes: list[EntryNote] = RelationField(
        foreign_key="decorator_entry_notes.entry_id",
        cardinality=Cardinality.ONE_TO_MANY,
        profiles=("detail",),
    )
    has_notes: bool = ProjectionField(loader=make(ExistsLoader, model=EntryNote))


class AuditEntry(BaseModel):
    __tablename__ = "decorator_audit"
    __store__ = AUDIT
    id: int = ColumnField(primary_key=True)
    label: str = ColumnField()


class RestrictedNote(BaseModel, RowScoped):
    __tablename__ = "decorator_notes"
    __store__ = AUDIT
    owner: str = ScopedField(Text, primary_key=True, scope="owner")
    id: int = ColumnField(primary_key=True)
    editor: str = ScopedField(Text, scope="editor", on="write", elevable=True)


class ReadCache(CountingCacheStore):
    def __init__(self) -> None:
        super().__init__()
        self.lookups: list[str] = []
        self.generations = CountingCacheStore()

    async def get_value(self, key: str, *, type: type[Any] | None = None) -> Any:
        self.lookups.append(key)
        return await super().get_value(key, type=type)

    def activity(self) -> tuple[int, int]:
        return (
            len(self.lookups) + len(self.multi_get_batches),
            len(self.set_ttls) + len(self.multi_set_batches),
        )


class Entries(DecoratedRepository[Entry, int]):
    @with_session_scope(write=True)
    async def patch_trial(
        self,
        session: AsyncSession,
        probe: DecoratedProbe,
        state: str,
        no_autoflush: bool,
        operation: Callable[[int], Awaitable[Entry | None]],
    ) -> tuple[Any, ...]:
        scope = InvocationScope.find_current()
        assert scope is not None
        scope.mutations = []
        async with session.begin_nested() as savepoint:
            model = get_compiled(Entry, metadata=self.session_manager.metadata)
            assert model is not None
            row = await session.get(model, ENTRY["id"])
            match state:
                case "pending-pk":
                    row.id = 9
                case "pending-label":
                    row.label = "pending"
                case "expired-column":
                    session.expire(row, ["label"])
            start = len(probe.statements)
            with session.no_autoflush if no_autoflush else nullcontext():
                result = await operation(ENTRY["id"])
            statements = probe.statements[start:]
            await savepoint.rollback()
        return result, statements, scope.participants[DEFAULT_STORE].wrote, scope.mutations

    async def patch(self, row_id: int) -> Entry | None:
        return await self.update(row_id, {})


class AuditEntries(DecoratedRepository[AuditEntry, int]):
    def __init__(self, *args: Any, entries: Entries, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.entries = entries
        self.tasks: list[asyncio.Task[Any] | None] = []

    @with_session_scope(write=True)
    async def patch_in_writer(self, session: AsyncSession, patch: Body) -> None:
        assert session is self.session_manager.active_session
        await patch()

    @cache_query(scope="list")
    @with_session_scope(write=False)
    async def count_with_entries(self, session: AsyncSession, key: str) -> int:
        self.tasks.append(asyncio.current_task())
        return int(await session.scalar(SELECT_ONE)) + await self.entries.count()

    @cache_query(scope="list")
    async def optional_session(self, key: str, session: AsyncSession | None = None) -> int:
        self.tasks.append(asyncio.current_task())
        return 0 if session is None else int(await session.scalar(SELECT_ONE))


class CrossStoreAuditEntries(AuditEntries):
    async def get_by_id(self, obj_id: int, profile: str = "default") -> AuditEntry | None:
        await self.entries.count()
        return await super().get_by_id(obj_id, profile=profile)


class ElevationRead(NamedTuple):
    pid: int
    current_user: str
    session_user: str
    flag: str
    visible: int


class RestrictedNotes(DecoratedRepository[RestrictedNote, tuple[str, int]]):
    @with_session_scope(write=False)
    async def inspect_read(self, session: AsyncSession) -> ElevationRead:
        setting = (await session.execute(ELEVATION_STATE)).one()
        assert session is self.session_manager.active_session
        return ElevationRead(*setting, await self.count())

    @with_session_scope(write=False)
    async def grant_in_read(
        self, session: AsyncSession, sink: ScopedElevationSink
    ) -> tuple[ElevationRead, ...]:
        before = await self.inspect_read()
        async with ElevationFrame.open(owns_transaction=False, sink=sink):
            await self.grant()
            during = await self.inspect_read()
        return before, during, await self.inspect_read()

    @staticmethod
    async def grant() -> None:
        assert DECISION.grant is not None
        await make(ElevableScope, scope="editor", policy=make(NotesPolicy)).elevate(
            DECISION, at=DECISION.grant.scope
        )


class CacheReads:
    def __init__(
        self,
        a: Entries,
        b: AuditEntries,
        cached_b: CachedRepository[AuditEntry, Any, Any, int],
        cache: ReadCache,
        probe_a: DecoratedProbe,
        probe_b: DecoratedProbe,
        executor: UseCaseExecutor,
        trace: list[str],
    ) -> None:
        self.a, self.b = a, b
        self.cached_b = cached_b
        self.cache = cache
        self.probe_a, self.probe_b = probe_a, probe_b
        self.executor = executor
        self.trace = trace
        self.query_selects: list[tuple[int, int]] = []

    def record_commit(self, connection: Any) -> None:
        self.trace.append("commit")

    async def patch(self) -> None:
        assert await self.cached_b.update(ENTRY["id"], {}) == make(AuditEntry, **ENTRY)

    async def query(self, key: str) -> int:
        a, b = self.probe_a.count_selects(), self.probe_b.count_selects()
        count = cast(int, await self.cached_b.count_with_entries(key))
        self.query_selects.append(
            (self.probe_a.count_selects() - a, self.probe_b.count_selects() - b)
        )
        return count

    async def twice(self) -> tuple[int, int]:
        return await self.query("query"), await self.query("query")

    async def in_read_only_use_case(self) -> tuple[int, int]:
        return cast(tuple[int, int], await self.executor.execute(Run(self.twice), read_only=True))

    async def in_joined_writer(self, key: str) -> int:
        async with SQLAlchemyUnitOfWork(self.a.session_manager):
            await self.a.create({"id": 42, "label": "pending"})
            return await self.query(key)

    async def in_owning_reader(self, key: str) -> int:
        return await self.a.during_read(lambda: self.query(key))

    async def in_held_reader(self, key: str) -> int:
        async with SQLAlchemyUnitOfWork(self.a.session_manager):
            await self.a.create({"id": 42, "label": "pending"})
            return await self.b.during_read(lambda: self.query(key))

    def budgets(self) -> tuple[tuple[int, int], ...]:
        return self.probe_a.budget(), self.probe_b.budget()
