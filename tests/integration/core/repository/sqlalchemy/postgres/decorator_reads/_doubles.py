"""Repositories, cache observations, and SQL traces for decorated reads."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from contextlib import nullcontext
from typing import Any, NamedTuple, TypeVar, cast

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from loom.core.authz.elevation import elevation_scope
from loom.core.cache import CachedRepository
from loom.core.cache.decorators import cache_query
from loom.core.engine.executor import UseCaseExecutor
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
from loom.core.stores.uow.scope import current_scope
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository, with_session_scope
from loom.stores.sqlalchemy.rls import elevate
from loom.stores.sqlalchemy.schema import get_compiled
from loom.stores.sqlalchemy.uow import SQLAlchemyUnitOfWork
from loom.testing import make
from tests.integration.rls.conftest import DECISION
from tests.integration.support.scope_doubles import Run
from tests.unit.core.cache._doubles import CountingCacheStore

from .._doubles import SessionProbe

AUDIT = StoreKey("audit")
ELEVATION_FLAG = "loom.scope.editor.any"
ELEVATION_STATE = text(
    "SELECT pg_backend_pid(), current_user, session_user, "
    f"coalesce(current_setting('{ELEVATION_FLAG}', true), '')"
)
ENTRY = {"id": 8, "label": "original"}
PROBE_SQL = text("SELECT 1")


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


class ReadProbe(SessionProbe):
    def __init__(self) -> None:
        super().__init__()
        self.statements: list[tuple[str, Any]] = []

    def statement(self, connection: Any, cursor: Any, sql: str, binds: Any, *args: Any) -> None:
        self.statements.append((sql, binds))

    def count_selects(self) -> int:
        return sum(sql.startswith("SELECT") for sql, _ in self.statements)

    def budget(self) -> tuple[int, int]:
        return len(self.sessions), self.checkouts


class ReadCache(CountingCacheStore):
    def __init__(self) -> None:
        super().__init__()
        self.lookups: list[str] = []

    async def get_value(self, key: str, *, type: type[Any] | None = None) -> Any:
        self.lookups.append(key)
        return await super().get_value(key, type=type)

    def activity(self) -> tuple[int, int]:
        return (
            len(self.lookups) + len(self.multi_get_batches),
            len(self.set_ttls) + len(self.multi_set_batches),
        )


Model = TypeVar("Model")
Id = TypeVar("Id")


class ReadRepository(SQLAlchemyRepository[Model, Id]):
    @with_session_scope(write=False)
    async def during_read(self, session: AsyncSession, body: Callable[[], Awaitable[Any]]) -> Any:
        assert await session.scalar(PROBE_SQL) == 1
        return await body()

    @with_session_scope(write=True)
    async def during_write(self, session: AsyncSession, body: Callable[[], Awaitable[Any]]) -> Any:
        assert session is self.session_manager.active_session
        return await body()


class Entries(ReadRepository[Entry, int]):
    @with_session_scope(write=True)
    async def patch_trial(
        self,
        session: AsyncSession,
        probe: ReadProbe,
        state: str,
        no_autoflush: bool,
        operation: Callable[[int], Awaitable[Entry | None]],
    ) -> tuple[Any, ...]:
        scope = current_scope()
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


class AuditEntries(ReadRepository[AuditEntry, int]):
    def __init__(self, *args: Any, entries: Entries, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.entries = entries
        self.tasks: list[asyncio.Task[Any] | None] = []

    @cache_query(scope="list")
    @with_session_scope(write=False)
    async def count_with_entries(self, session: AsyncSession, key: str) -> int:
        self.tasks.append(asyncio.current_task())
        return int(await session.scalar(PROBE_SQL)) + await self.entries.count()

    @cache_query(scope="list")
    async def optional_session(self, key: str, session: AsyncSession | None = None) -> int:
        self.tasks.append(asyncio.current_task())
        return 0 if session is None else int(await session.scalar(PROBE_SQL))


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


class RestrictedNotes(ReadRepository[RestrictedNote, tuple[str, int]]):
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
        async with elevation_scope(owns_transaction=False, sink=sink):
            await self.grant()
            during = await self.inspect_read()
        return before, during, await self.inspect_read()

    @staticmethod
    async def grant() -> None:
        assert DECISION.grant is not None
        await elevate("editor", DECISION, at=DECISION.grant.scope)


class CacheReads:
    def __init__(
        self,
        a: Entries,
        b: AuditEntries,
        cached_b: CachedRepository[AuditEntry, Any, Any, int],
        cache: ReadCache,
        probe_a: ReadProbe,
        probe_b: ReadProbe,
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
        return cast(int, await self.a.during_read(lambda: self.query(key)))

    async def in_held_reader(self, key: str) -> int:
        async with SQLAlchemyUnitOfWork(self.a.session_manager):
            await self.a.create({"id": 42, "label": "pending"})
            return cast(int, await self.b.during_read(lambda: self.query(key)))

    def budgets(self) -> tuple[tuple[int, int], ...]:
        return self.probe_a.budget(), self.probe_b.budget()
