"""Models and doubles for this test package."""

from __future__ import annotations

import itertools
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, time
from enum import Enum, IntEnum, StrEnum
from typing import Any, Protocol, TypeVar
from uuid import UUID

import msgspec
from sqlalchemy import event, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from loom.core.command import Command
from loom.core.model import (
    JSON,
    BaseModel,
    ColumnField,
    ColumnType,
    DateTime,
    EncryptedField,
    LoomStruct,
    ServerDefault,
    String,
)
from loom.core.model.enums import Cardinality
from loom.core.model.keys import BusinessKey
from loom.core.model.relation import RelationField
from loom.core.stores.catalog import DEFAULT_STORE, StoreKey
from loom.core.stores.elevation import ScopedElevationSink
from loom.core.stores.repository import CursorCodec
from loom.core.stores.uow.coordinator import ROLLBACK_TIMEOUT_S, OrderedCommits
from loom.core.stores.uow.scope import Frame, InvocationScope
from loom.rest.model import RestInterface
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository, with_session_scope
from loom.stores.sqlalchemy.schema import compile_all, get_compiled
from loom.stores.sqlalchemy.session_manager import SessionManager
from loom.stores.sqlalchemy.uow import SQLAlchemyUnitOfWorkFactory
from loom.testing import make
from tests.helpers.elevation import declaring

_token_counter = itertools.count(1)


def _next_token() -> str:
    return f"tok-{next(_token_counter)}"


class _Item(BaseModel):
    __tablename__ = "bulk_items"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    sku: str = ColumnField(length=32, unique=True)
    qty: int = ColumnField(default=0)
    note: str | None = ColumnField(nullable=True, default=None)
    token: str = ColumnField(length=32, default=_next_token)
    created_at: datetime = ColumnField(server_default=ServerDefault.NOW)


class _Seat(BaseModel):
    __tablename__ = "bulk_seats"
    __business_key__ = BusinessKey("venue", "number")

    id: int = ColumnField(primary_key=True, autoincrement=True)
    venue: str = ColumnField(length=32)
    number: int = ColumnField()


class _Asset(BaseModel):
    __tablename__ = "default_assets"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    name: str = ColumnField(length=32)
    fields_present: list[str] = ColumnField()
    rank: int = ColumnField()


class _OffsetRow(BaseModel):
    __tablename__ = "offset_rows"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    rank: int = ColumnField()


class _CreateRow(Command, frozen=True):
    rank: int


_RANKS = [1, 2, 2, 3, 3]


class _Row(BaseModel):
    __tablename__ = "store_session_rows"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    name: str = ColumnField(length=32, unique=True)


class _Badge(BaseModel):
    __tablename__ = "unset_badges"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    label: str | msgspec.UnsetType = msgspec.UNSET
    note: str | None | msgspec.UnsetType = msgspec.UNSET


AUDIT = StoreKey("audit")
JOINED_AUDIT = make(Frame, primary=DEFAULT_STORE, joined=frozenset({AUDIT}))
READ_ONLY = make(Frame, primary=None)


@dataclass(frozen=True)
class _Stores:
    default: SessionManager
    audit: SessionManager

    def coordinator(self, rollback_timeout: float = ROLLBACK_TIMEOUT_S) -> OrderedCommits:
        return OrderedCommits(
            {
                DEFAULT_STORE: SQLAlchemyUnitOfWorkFactory(self.default),
                AUDIT: SQLAlchemyUnitOfWorkFactory(self.audit),
            },
            rollback_timeout=rollback_timeout,
        )

    def elevation_sink(self) -> ScopedElevationSink:
        return ScopedElevationSink(
            {
                DEFAULT_STORE: declaring(self.default, "editor"),
                AUDIT: declaring(self.audit, "reviewer"),
            },
            None,
        )

    async def begin_transaction(self, key: StoreKey) -> None:
        manager = self.default if key == DEFAULT_STORE else self.audit
        session = manager.active_session
        assert session is not None
        await session.connection()

    @asynccontextmanager
    async def read_only_execution(self) -> AsyncIterator[InvocationScope]:
        async with (
            InvocationScope.open(self.coordinator(), read_only=True) as scope,
            scope.frame(READ_ONLY),
        ):
            yield scope

    @asynccontextmanager
    async def joined_execution(
        self, rollback_timeout: float = ROLLBACK_TIMEOUT_S
    ) -> AsyncIterator[InvocationScope]:
        async with (
            InvocationScope.open(self.coordinator(rollback_timeout)) as scope,
            scope.frame(JOINED_AUDIT),
        ):
            yield scope


class _InvocationFailed(Exception):
    pass


_INSERT = text("INSERT INTO store_session_rows (name) VALUES (:name)")
_COUNT = text("SELECT count(*) FROM store_session_rows")


class _AuditRows(SQLAlchemyRepository[_Row, int]):
    @classmethod
    async def over(cls, manager: SessionManager, codec: CursorCodec) -> _AuditRows:
        """Create the rows table and bind its repository to the store."""
        compile_all(_Row)
        compiled = get_compiled(_Row)
        assert compiled is not None
        async with manager.engine.begin() as connection:
            await connection.run_sync(compiled.metadata.create_all)
        return cls(manager, _Row, cursor_codec=codec)

    @with_session_scope(write=True)
    async def insert_raw(self, session: AsyncSession, name: str) -> None:
        await session.execute(_INSERT, {"name": name})

    async def write_joined(
        self,
        stores: _Stores,
        *,
        failure: _InvocationFailed | None = None,
        rollback_timeout: float = ROLLBACK_TIMEOUT_S,
    ) -> None:
        async with stores.joined_execution(rollback_timeout):
            await self.insert_raw("joined")
            if failure is not None:
                raise failure

    async def operation_insert(self, name: str, *, write: bool = True) -> None:
        async with self.session_manager.operation_session(write=write) as session:
            await session.execute(_INSERT, {"name": name})

    def record_checkouts(self) -> list[object]:
        checkouts: list[object] = []
        pool = self.session_manager.engine.sync_engine.pool
        event.listen(pool, "checkout", lambda *args: checkouts.append(args))
        return checkouts

    @with_session_scope(write=False)
    async def count_raw(self, session: AsyncSession) -> int:
        result = await session.execute(_COUNT)
        return int(result.scalar_one())

    @with_session_scope(write=False)
    async def first_instance(self, session: AsyncSession) -> Any:
        """An ORM instance, used once the session is gone."""
        return (await session.execute(select(self._effective_sa_model))).scalars().first()


class _Doc(BaseModel):
    __tablename__ = "typed_docs"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    stamped_at: datetime = ColumnField(DateTime(tz=False))
    meta: dict[str, Any] = ColumnField(JSON)


class _CreateDoc(Command, frozen=True):
    stamped_at: datetime
    meta: dict[str, Any]


class _State(StrEnum):
    OPEN = "open"
    CLOSED = "closed"


class _Level(IntEnum):
    LOW = 1
    HIGH = 2


class _Case(BaseModel):
    __tablename__ = "typed_cases"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    state: _State = ColumnField(length=16)
    level: _Level = ColumnField()


class _CreateCase(Command, frozen=True):
    state: _State
    level: _Level


class _Shade(Enum):
    LIGHT = "light"
    DARK = "dark"


class _Swatch(BaseModel):
    __tablename__ = "typed_swatches"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    shade: _Shade = ColumnField(String(16))


class _CreateSwatch(Command, frozen=True):
    shade: _Shade


class _Mark(BaseModel):
    __tablename__ = "typed_marks"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    shade: _Shade = ColumnField(JSON)
    noted_at: datetime = ColumnField(JSON)


class _CreateMark(Command, frozen=True):
    shade: _Shade
    noted_at: datetime


class _Slot(BaseModel):
    __tablename__ = "typed_slots"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    opens_at: time = ColumnField()
    noted_at: time = ColumnField(JSON)
    closes_at: time = ColumnField(ColumnType("Time", kwargs=(("timezone", True),)))


class _CreateSlot(Command, frozen=True):
    opens_at: time
    noted_at: time
    closes_at: time


class _TypedBadge(BaseModel):
    __tablename__ = "typed_badges"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    ref: UUID = ColumnField()


class _CreateBadge(Command, frozen=True):
    ref: UUID


class _Pass(BaseModel):
    __tablename__ = "typed_passes"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    ref: UUID


class _CreatePass(Command, frozen=True):
    ref: UUID


class _CustomerOut(LoomStruct, rename="camel"):
    id: int
    full_name: str


class _Customer(BaseModel):
    __tablename__ = "typed_customers"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    full_name: str = ColumnField(length=64)


class _Ticket(BaseModel):
    __tablename__ = "typed_tickets"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    customer_id: int = ColumnField(foreign_key="typed_customers.id")
    customer: _CustomerOut | None = RelationField(
        foreign_key="typed_customers.id", cardinality=Cardinality.MANY_TO_ONE
    )
    tags: list[dict[str, Any]] = RelationField(
        foreign_key="typed_tags.ticket_id",
        cardinality=Cardinality.ONE_TO_MANY,
        profiles=("with_tags",),
        depends_on=("typed_tags:ticket_id",),
    )


class _Tag(BaseModel):
    __tablename__ = "typed_tags"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    ticket_id: int = ColumnField(foreign_key="typed_tickets.id")
    label_text: str = ColumnField(length=32)


class _CreateCustomer(Command, frozen=True):
    full_name: str


class _CreateTicket(Command, frozen=True):
    customer_id: int


class _CreateTag(Command, frozen=True):
    ticket_id: int
    label_text: str


RepositoryModel = TypeVar("RepositoryModel", bound=BaseModel)


class TypedRepositoryFor(Protocol):
    def __call__(
        self, model: type[RepositoryModel], /
    ) -> SQLAlchemyRepository[RepositoryModel, int]: ...


class _Payee(BaseModel):
    __tablename__ = "enc_payees"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    tax_id: str | None = EncryptedField(default=None)


class _Invoice(BaseModel):
    __tablename__ = "enc_invoices"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    payee_id: int | None = ColumnField(foreign_key="enc_payees.id", default=None)
    iban: str = EncryptedField()
    notes: str | None = EncryptedField(default=None)
    payee: _Payee | None = RelationField(
        foreign_key="enc_payees.id", cardinality=Cardinality.MANY_TO_ONE
    )


class _Receipt(BaseModel):
    __tablename__ = "enc_receipts"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    number: str = ColumnField(length=20)


class _InvoiceApi(RestInterface[_Invoice]):
    prefix = "/invoices"
    auto = True
    include = ("get",)


class _InvoiceSnapshot(BaseModel):
    __tablename__ = "enc_snapshots"

    id: int = ColumnField(primary_key=True)
    body: _Invoice | None = ColumnField(JSON, default=None)


class RaisedChain:
    """An exception and everything reachable through ``__cause__`` and ``__context__``."""

    def __init__(self, raised: BaseException) -> None:
        self.raised = raised

    @property
    def errors(self) -> list[BaseException]:
        found: list[BaseException] = []
        pending: list[BaseException | None] = [self.raised]
        while pending:
            error = pending.pop()
            if error is None or error in found:
                continue
            found.append(error)
            pending.extend((error.__cause__, error.__context__))
        return found

    @property
    def shown(self) -> str:
        """Every ``str``, ``repr`` and ``params`` along the chain."""
        return " ".join(
            f"{error} {error!r} {getattr(error, 'params', None)!r}" for error in self.errors
        )
