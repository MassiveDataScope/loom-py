"""Models and doubles for this test package."""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import date, datetime, time
from enum import Enum
from typing import Annotated, Any, cast
from uuid import UUID

from sqlalchemy import text, update
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, AsyncSession

from loom.core.cache import CachedRepository, GenerationalDependencyResolver
from loom.core.cache.decorators import cache_query
from loom.core.command import Command
from loom.core.engine.compiler import UseCaseCompiler
from loom.core.engine.executor import UseCaseExecutor
from loom.core.engine.post_commit import PostCommitChannel
from loom.core.model import (
    BaseModel,
    ColumnField,
    ColumnType,
    DateTime,
    EncryptedField,
    Postgres,
    ProjectionField,
    Real,
    ServerDefault,
    String,
)
from loom.core.model.enums import Cardinality
from loom.core.model.relation import RelationField
from loom.core.projection.loaders import JoinFieldsLoader
from loom.core.stores.catalog import DEFAULT_STORE
from loom.core.stores.repository.mutation import MutationEvent
from loom.core.stores.repository.query import PageParams
from loom.core.stores.uow.coordinator import OrderedCommits
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository
from loom.stores.sqlalchemy.session_manager import SessionManager
from loom.stores.sqlalchemy.transactional import transactional
from loom.stores.sqlalchemy.uow import SQLAlchemyUnitOfWorkFactory
from loom.testing import make
from tests.docs.examples.sealed_invoices import InvoiceRepository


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


class RejectedWrite(Exception):
    """Abort the transaction after the nested write."""


class InvocationTable:
    """Write from the invocation and observe commits from a separate engine."""

    def __init__(self, name: str, manager: SessionManager, observer: AsyncEngine) -> None:
        self.name = name
        self._manager = manager
        self._observer = observer
        self.executor = UseCaseExecutor(UseCaseCompiler(), coordinator=self.coordinator())

    def coordinator(self) -> OrderedCommits:
        return OrderedCommits({DEFAULT_STORE: SQLAlchemyUnitOfWorkFactory(self._manager)})

    def checked_out(self) -> int:
        return self._manager.engine.pool.checkedout()  # type: ignore[attr-defined]

    async def insert(self, row_id: int) -> None:
        session = self._manager.active_session
        assert session is not None
        await session.execute(
            text(f"INSERT INTO {self.name} (id, payload) VALUES (:id, 'p')"), {"id": row_id}
        )

    async def visible_ids(self) -> list[int]:
        """Read in the store's participant session, or in one of our own."""
        session = self._manager.active_session
        if session is not None:
            return await self._ids(session)
        async with self._manager.session() as own:
            return await self._ids(own)

    async def committed_ids(self) -> list[int]:
        async with self._observer.connect() as observer:
            return await self._ids(observer)

    async def terminate_own_backend(self) -> None:
        session = self._manager.active_session
        assert session is not None
        pid = (await session.execute(text("SELECT pg_backend_pid()"))).scalar_one()
        async with self._observer.connect() as observer:
            await observer.execute(text("SELECT pg_terminate_backend(:pid)"), {"pid": pid})

    async def _ids(self, connection: AsyncSession | AsyncConnection) -> list[int]:
        return list(await connection.scalars(text(f"SELECT id FROM {self.name} ORDER BY id")))


class SessionProbe:
    """Track physical session lifetimes and allow a deterministic cancellation."""

    def __init__(self) -> None:
        self.sessions: list[AsyncSession] = []
        self.closed: list[AsyncSession] = []
        self.close_started = asyncio.Event()
        self.allow_close = asyncio.Event()
        self.allow_close.set()
        self.loans = 0
        self.checkouts = 0
        self.peak = 0

    def checkout(self, *args: object) -> None:
        self.loans += 1
        self.checkouts += 1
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


FIRST_IBAN = "ES9121000418450200051332"
SECOND_IBAN = "DE89370400440532013000"


_BLOCKS_ANOTHER = text(
    "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE NOT granted "
    "AND pg_backend_pid() = ANY(pg_blocking_pids(pid)))"
)


class VaultCustomer(BaseModel):
    __tablename__ = "loom_it_vault_customers"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    tax_id: str = EncryptedField()


class VaultInvoice(BaseModel):
    __tablename__ = "loom_it_vault_invoices"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    customer_id: int | None = ColumnField(foreign_key="loom_it_vault_customers.id", default=None)
    number: str | None = ColumnField(String(20), unique=True, default=None)
    iban: str = EncryptedField()
    notes: str | None = EncryptedField(default=None)
    customer: VaultCustomer | None = RelationField(
        foreign_key="loom_it_vault_customers.id", cardinality=Cardinality.MANY_TO_ONE
    )
    customer_tax_ids: list[dict[str, Any]] = ProjectionField(
        loader=JoinFieldsLoader(model=VaultCustomer, value_columns=("tax_id",)),
        profiles=("with_tax_ids",),
        default=[],
    )


@dataclass(frozen=True)
class Vault:
    """A running application serving invoices and their customers, with encrypted columns."""

    invoices: SQLAlchemyRepository[VaultInvoice, int]
    customers: SQLAlchemyRepository[VaultCustomer, int]
    manager: SessionManager

    async def rows(self, statement: str) -> list[tuple[Any, ...]]:
        """The rows *statement* reads straight from the database."""
        async with self.manager.engine.connect() as connection:
            return [tuple(row) for row in await connection.execute(text(statement))]

    async def made_unopenable(self, invoice_id: int) -> None:
        """Put the sealed notes of invoice 2 in the IBAN of *invoice_id*, which cannot open them."""
        async with self.manager.engine.begin() as connection:
            await connection.execute(
                text(
                    "UPDATE loom_it_vault_invoices SET iban ="
                    " (SELECT notes FROM loom_it_vault_invoices WHERE id = 2) WHERE id = :id"
                ),
                {"id": invoice_id},
            )

    def resealer(self) -> InvoiceRepository:
        """The repository of the encrypted fields guide, over the invoices of this vault."""
        return InvoiceRepository(
            self.manager, VaultInvoice, cursor_codec=self.invoices.cursor_codec
        )

    async def resealed_while_changed(self, invoice_id: int, iban: str) -> None:
        """Re-seal while another transaction holds *iban* for the invoice, uncommitted.

        That transaction commits once the re-seal waits for the row.
        """
        invoices = self.manager.metadata.tables[VaultInvoice.__tablename__]
        change = update(invoices).where(invoices.c.id == invoice_id).values(iban=iban)
        async with asyncio.timeout(10), self.manager.engine.connect() as other:
            await other.execute(change)
            resealing = asyncio.create_task(self.resealer().reseal(batch_size=10))
            while not (resealing.done() or await other.scalar(_BLOCKS_ANOTHER)):
                await asyncio.sleep(0.01)
            await other.commit()
            await resealing

    async def created(self) -> list[str]:
        """The IBANs ``create`` returns."""
        return [(await self.invoices.create({"iban": FIRST_IBAN})).iban]

    async def created_in_bulk(self) -> list[str]:
        """The IBANs ``create_many`` returns."""
        rows = await self.invoices.create_many([{"iban": FIRST_IBAN}, {"iban": SECOND_IBAN}])
        return [row.iban for row in rows]

    async def updated(self) -> list[str]:
        """The IBANs ``update`` returns for a stored invoice."""
        row = await self.invoices.create({"iban": FIRST_IBAN})
        changed = await self.invoices.update(row.id, {"iban": SECOND_IBAN})
        return [cast(VaultInvoice, changed).iban]

    async def fetched(self) -> list[str]:
        """The IBANs ``get_by_id`` returns for a stored invoice."""
        row = await self.invoices.create({"iban": FIRST_IBAN})
        return [cast(VaultInvoice, await self.invoices.get_by_id(row.id)).iban]

    async def listed(self) -> list[str]:
        """The IBANs ``list_paginated`` returns for two stored invoices, in id order."""
        await self.invoices.create({"iban": FIRST_IBAN})
        await self.invoices.create({"iban": SECOND_IBAN})
        page = await self.invoices.list_paginated(make(PageParams, page=1, limit=10))
        return [row.iban for row in sorted(page.items, key=lambda row: row.id)]
