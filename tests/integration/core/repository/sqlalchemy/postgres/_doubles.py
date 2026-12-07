"""Models and doubles for this test package."""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from contextvars import ContextVar
from datetime import date, datetime, time
from enum import Enum
from typing import Annotated, Any
from uuid import UUID

from sqlalchemy import insert, text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession

from loom.core.cache import CachedRepository, GenerationalDependencyResolver
from loom.core.cache.decorators import cache_query
from loom.core.command import Command
from loom.core.engine.post_commit import PostCommitChannel
from loom.core.errors import ScopeOwnershipError
from loom.core.model import (
    BaseModel,
    Cardinality,
    ColumnField,
    ColumnType,
    DateTime,
    Postgres,
    ProjectionField,
    Real,
    RelationField,
    ServerDefault,
    String,
)
from loom.core.projection.loaders import ExistsLoader
from loom.core.stores.repository.mutation import MutationEvent
from loom.core.stores.uow.scope import current_scope
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository, with_session_scope
from loom.stores.sqlalchemy.session_manager import SessionManager
from loom.stores.sqlalchemy.transactional import transactional
from loom.stores.sqlalchemy.uow import SQLAlchemyUnitOfWork
from loom.testing import make


class AcmeBulkSku(BaseModel):
    __tablename__ = "loom_it_bulk_skus"

    id: int = ColumnField(primary_key=True)
    code: str = ColumnField(length=32, unique=True)


_ROLE = "loom_it_cache_scope_reader"


_PASSWORD = "loom_it_cache_scope_reader"


_TENANT_SETTING = "loom.scope.tenant"


_ELEVATED_SETTING = "loom.scope.tenant.any"


_APP_TENANT_SETTING = "app.tenant_id"


_settings: ContextVar[Mapping[str, str] | None] = ContextVar("_settings", default=None)


class Note(BaseModel):
    __tablename__ = "loom_it_cache_scope_notes"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    tenant: str = ColumnField()
    body: str = ColumnField()


class NoteRepository(SQLAlchemyRepository[Note, int]):
    """Adds the two kinds of custom cached read on top of the stock repository."""

    @cache_query(scope="list")
    async def bodies(self) -> list[str]:
        async with self.session_manager.session() as session:
            rows = await session.execute(text(f"SELECT body FROM {_TABLE} ORDER BY body"))
            return list(rows.scalars())

    @cache_query(scope="entity")
    async def body_of(self, note_id: int) -> str:
        async with self.session_manager.session() as session:
            rows = await session.execute(
                text(f"SELECT body FROM {_TABLE} WHERE id = :id"), {"id": note_id}
            )
            return rows.scalar_one_or_none() or ""


_TABLE = Note.__tablename__


_RLS_STATEMENTS = (
    f"ALTER TABLE {_TABLE} ENABLE ROW LEVEL SECURITY",
    f"ALTER TABLE {_TABLE} FORCE ROW LEVEL SECURITY",
    # The tenant comes from loom's scope setting or, for a product that sets
    # its own, from app.tenant_id; the elevation flag shows every row.
    f"CREATE POLICY tenant_notes ON {_TABLE} USING ("
    f"tenant = COALESCE(NULLIF(current_setting('{_TENANT_SETTING}', true), ''),"
    f" NULLIF(current_setting('{_APP_TENANT_SETTING}', true), ''))"
    f" OR current_setting('{_ELEVATED_SETTING}', true) = 'on')",
    f"DROP ROLE IF EXISTS {_ROLE}",
    f"CREATE ROLE {_ROLE} LOGIN NOSUPERUSER NOBYPASSRLS PASSWORD '{_PASSWORD}'",
    f"GRANT SELECT ON {_TABLE} TO {_ROLE}",
    f"INSERT INTO {_TABLE} (tenant, body) VALUES ('a', 'a1'), ('a', 'a2'), ('b', 'b1')",
)


_NOTE_TEARDOWN_STATEMENTS = (
    f"DROP TABLE IF EXISTS {_TABLE}",
    f"DROP OWNED BY {_ROLE}",
    f"DROP ROLE IF EXISTS {_ROLE}",
)


def _note_scope_settings() -> Mapping[str, str]:
    return _settings.get() or {}


class AcmeAsset(BaseModel):
    __tablename__ = "loom_it_default_assets"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    name: str = ColumnField(length=32)
    fields_present: list[str] = ColumnField()


class Measurement(BaseModel):
    __tablename__ = "loom_it_measurements"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    level: Annotated[float, Real]
    samples: Annotated[list[float] | None, Postgres.ARRAY(Real)] = None


class CreateMeasurement(Command, frozen=True):
    level: float
    samples: list[float] | None = None


_tenant: ContextVar[str] = ContextVar("_tenant", default="")


_START = datetime(2026, 9, 6, 12, 0)


class Reading(BaseModel):
    __tablename__ = "loom_it_cursor_readings"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    taken_at: datetime = ColumnField(DateTime(tz=False))


class CreateReading(Command, frozen=True):
    taken_at: datetime


def _reading_scope_settings() -> Mapping[str, str]:
    return {"loom.scope.tenant": _tenant.get()}


class Shade(Enum):
    LIGHT = "light"
    DARK = "dark"


class Sample(BaseModel):
    __tablename__ = "loom_it_typed_filter_samples"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    shade: Shade = ColumnField(String(16))
    seen_at: datetime = ColumnField()
    ref: UUID = ColumnField(Postgres.UUID)
    inferred_ref: UUID = ColumnField()
    due_on: date = ColumnField()
    opens_at: time = ColumnField()
    closes_at: time = ColumnField(ColumnType("Time", kwargs={"timezone": True}))


class CreateSku(Command, frozen=True):
    id: int
    code: str | None = None


class AcmeBulkTag(BaseModel):
    __tablename__ = "loom_it_bulk_tags"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    label: str = ColumnField(length=32)
    created_at: datetime = ColumnField(server_default=ServerDefault.NOW)
    attributes: dict[str, Any] | None = ColumnField(default=None)


class CreateTag(Command, frozen=True):
    label: str
    id: int | None = None


class GeneratedRow(BaseModel):
    __tablename__ = "loom_it_bulk_generated"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    created_at: datetime = ColumnField(server_default=ServerDefault.NOW, unique=True)


class TagNote(BaseModel):
    __tablename__ = "loom_it_bulk_tag_notes"

    id: int = ColumnField(primary_key=True)
    tag_id: int = ColumnField(foreign_key="loom_it_bulk_noted_tags.id")


class NotedTag(AcmeBulkTag):
    __tablename__ = "loom_it_bulk_noted_tags"

    notes: list[TagNote] = RelationField(
        foreign_key="loom_it_bulk_tag_notes.tag_id",
        cardinality=Cardinality.ONE_TO_MANY,
        profiles=("detail",),
    )
    has_notes: bool = ProjectionField(loader=make(ExistsLoader, model=TagNote))


class RejectedWrite(Exception):
    """Abort the transaction after the nested write."""


class NestedWriteRepository(SQLAlchemyRepository[AcmeBulkSku, int]):
    @with_session_scope(write=True)
    async def create_then_reject(self, session: AsyncSession) -> None:
        await session.execute(insert(self._effective_sa_model).values(id=1, code="outer"))
        await super().create({"id": 2, "code": "inner"})
        raise RejectedWrite("outer write rejected")


class SessionProbe:
    """Track physical session lifetimes and allow a deterministic cancellation."""

    def __init__(self) -> None:
        self.sessions: list[AsyncSession] = []
        self.closed: list[AsyncSession] = []
        self.close_started = asyncio.Event()
        self.allow_close = asyncio.Event()
        self.allow_close.set()
        self.loans = 0
        self.peak = 0

    def checkout(self, *args: object) -> None:
        self.loans += 1
        self.peak = max(self.peak, self.loans)

    def checkin(self, *args: object) -> None:
        self.loans -= 1

    async def wait_for_blocked_insert(self, observer: AsyncConnection) -> None:
        waiting = text(
            "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE NOT granted "
            "AND relation = 'loom_it_bulk_skus'::regclass AND mode = 'RowExclusiveLock')"
        )
        while not await observer.scalar(waiting):
            await asyncio.sleep(0.01)

    def instrument(self) -> type[AsyncSession]:
        probe = self

        class ObservedSession(AsyncSession):
            def __init__(self, **options: Any) -> None:
                super().__init__(**options)
                probe.sessions.append(self)

            async def close(self) -> None:
                probe.close_started.set()
                await probe.allow_close.wait()
                await super().close()
                probe.closed.append(self)

        return ObservedSession


class TracedResolver(GenerationalDependencyResolver):
    def __init__(self, cache: Any, trace: list[str]) -> None:
        super().__init__(cache)
        self.trace = trace

    async def bump_from_events(self, events: tuple[MutationEvent, ...]) -> None:
        self.trace.append("tagged-cache" if any(event.tags for event in events) else "cache")
        await super().bump_from_events(events)


class TransactionTrace:
    def __init__(
        self,
        manager: SessionManager,
        repository: CachedRepository[AcmeBulkSku, Any, Any, int],
        trace: list[str],
    ) -> None:
        self.session_manager = manager
        self.repository = repository
        self.trace = trace
        self.events: tuple[MutationEvent, ...] = ()

    @transactional
    async def outer(self) -> None:
        await self.repository.create({"id": 1, "code": "outer"})
        await self.inner()

    @transactional
    async def reject(self) -> None:
        await self.outer()
        raise RejectedWrite("outer write rejected")

    @transactional
    async def inner(self) -> None:
        await self.repository.create({"id": 2, "code": "inner"})
        channel = PostCommitChannel.active_channel()
        assert channel is not None
        channel.enqueue_publish(self.publish)

    def publish(self) -> None:
        self.trace.append("publish")

    async def on_transaction_committed(self, events: tuple[MutationEvent, ...]) -> None:
        self.events = events
        self.trace.append("hook")

    def committed(self, connection: object) -> None:
        self.trace.append("commit")

    def rolled_back(self, connection: object) -> None:
        self.trace.append("rollback")


class DecoratedRepository(SQLAlchemyRepository[AcmeBulkSku, int]):
    @with_session_scope(write=False)
    async def read_other(
        self, session: AsyncSession, other: SQLAlchemyRepository[AcmeBulkSku, int]
    ) -> AcmeBulkSku | None:
        return await other.get_by_id(1)

    @cache_query(scope="list")
    @with_session_scope(write=False)
    async def codes(self, session: AsyncSession) -> list[str]:
        rows = await session.execute(text("SELECT code FROM loom_it_bulk_skus ORDER BY id"))
        return list(rows.scalars())

    @with_session_scope(write=False)
    async def write_from_read(self, session: AsyncSession) -> None:
        await super().create({"id": 1, "code": "read-only"})

    @with_session_scope(write=True)
    async def write_across_repositories(
        self, session: AsyncSession, other: SQLAlchemyRepository[AcmeBulkSku, int]
    ) -> None:
        await session.execute(insert(self._effective_sa_model).values(id=1, code="direct"))
        await super().create({"id": 2, "code": "super"})
        await other.create({"id": 3, "code": "other"})
        raise RejectedWrite("outer write rejected")

    @with_session_scope(write=True)
    async def write_in_unit_of_work(self, session: AsyncSession) -> None:
        async with SQLAlchemyUnitOfWork(self.session_manager) as nested:
            assert nested.session is session
            await super().create({"id": 1, "code": "joined"})

    @with_session_scope(write=True)
    async def fan_out(
        self, session: AsyncSession, other: SQLAlchemyRepository[AcmeBulkSku, int]
    ) -> ScopeOwnershipError:
        (error,) = await asyncio.gather(
            other.create({"id": 1, "code": "child"}), return_exceptions=True
        )
        assert isinstance(error, ScopeOwnershipError)
        assert current_scope().mutations == []
        return error

    @with_session_scope(write=True)
    async def write_cached(
        self, session: AsyncSession, cached: CachedRepository[AcmeBulkSku, Any, Any, int]
    ) -> None:
        await cached.create({"id": 1, "code": "cached"})

    @with_session_scope(write=True)
    async def reject_cached(
        self, session: AsyncSession, cached: CachedRepository[AcmeBulkSku, Any, Any, int]
    ) -> None:
        await self.write_cached(cached)
        raise RejectedWrite("outer write rejected")
