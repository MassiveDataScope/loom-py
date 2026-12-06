"""Backend contract suite fixtures (FR-014).

Every backend runs the same tests over the same neutral ``AcmeContractOrder`` model; a
test that needs a capability the backend does not declare skips with the
capability name. Expected query results come from :func:`oracle`, a pure
Python evaluation of the seed data, so one ``QuerySpec`` must yield the same
rows on every backend. Mongo runs twice: ``mongo`` autocommits through
:class:`NoOpMongoUnitOfWork`, and ``mongo-transactional`` joins
:class:`MongoUnitOfWork`.
"""

from __future__ import annotations

import re
import weakref
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, time
from enum import StrEnum
from typing import Annotated, Any, cast
from uuid import UUID

import msgspec
import pytest
from sqlalchemy import select

from loom.core.command import Command, Patch
from loom.core.model import (
    BaseModel,
    BusinessKey,
    ColumnField,
    CreatedAtField,
    DateTime,
    KeyHash,
    LoomStruct,
    ModelDeclaration,
    ProjectionField,
    ServerDefault,
    String,
    UpdatedAtField,
)
from loom.core.stores.catalog import DEFAULT_STORE
from loom.core.stores.repository import CursorCodec, FilterGroup, FilterOp, FilterSpec, SortSpec
from loom.core.stores.uow.abc import UnitOfWork
from loom.stores.dynamodb.repository import DynamoDBRepository
from loom.stores.dynamodb.uow import DynamoDBUnitOfWork
from loom.stores.mongo.repository import MongoRepository
from loom.stores.mongo.uow import MongoSessions, MongoUnitOfWork, NoOpMongoUnitOfWork
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository
from loom.stores.sqlalchemy.schema import compile_all, get_compiled
from loom.stores.sqlalchemy.uow import SQLAlchemyUnitOfWork
from loom.testing import make
from loom.testing.in_memory import InMemoryRepository
from tests.helpers.aws import moto_client
from tests.helpers.persistence import open_session_manager_at

from ..mongo._fake import FakeMongoClient
from ._doubles import STANDARD_CAPABILITIES, LabelProjection

_TABLE = "contract_orders"


class OrderStatus(StrEnum):
    PENDING = "pending"
    PAID = "paid"
    CANCELLED = "cancelled"


class AcmeContractOrder(BaseModel):
    __tablename__ = _TABLE

    id: int = ColumnField(primary_key=True)
    customer: str = ColumnField(length=32)
    amount: int = ColumnField()
    status: OrderStatus = ColumnField(String(16))
    # Naive: sqlite stores no offset, so an aware value would not round-trip.
    created_at: datetime = ColumnField(DateTime(tz=False))
    note: str | None = ColumnField(nullable=True, default=None)
    tags: list[str] = []
    priority: int = 0


class CreateOrder(Command, frozen=True):
    customer: str
    amount: int
    status: OrderStatus
    created_at: datetime
    note: str | None = None
    id: int | None = None
    tags: list[str] = []
    priority: int = 0


class UpdateOrder(Command, frozen=True):
    status: OrderStatus | msgspec.UnsetType = msgspec.UNSET
    amount: int | msgspec.UnsetType = msgspec.UNSET
    note: Patch[str]
    tags: list[str] | msgspec.UnsetType = msgspec.UNSET
    priority: int | msgspec.UnsetType = msgspec.UNSET


LISTING_NAMESPACE = UUID("6ba7b811-9dad-11d1-80b4-00c04fd430c8")


class AcmeContractListing(BaseModel):
    """A listing whose id is derived from the portal it is published on and its reference."""

    __tablename__ = "contract_listings"
    __business_key__ = BusinessKey("portal", "external_id")

    id: str = ColumnField(primary_key=True, derived=KeyHash.uuid5(LISTING_NAMESPACE), length=36)
    portal: str = ColumnField(length=32)
    external_id: str = ColumnField(length=32)
    title: str | None = ColumnField(nullable=True, default=None)


class AcmeContractSlot(BaseModel):
    """A booking slot unique per portal and slot number, under a random id."""

    __tablename__ = "contract_slots"
    __business_key__ = BusinessKey("portal", "slot")

    id: str = ColumnField(primary_key=True, length=36)
    portal: str = ColumnField(length=32)
    slot: int = ColumnField()


class AcmeContractLine(BaseModel):
    """An order line keyed by the order and its line number together."""

    __tablename__ = "contract_lines"

    order_id: int = ColumnField(primary_key=True)
    line_no: int = ColumnField(primary_key=True)
    quantity: int = ColumnField()


class CreateLine(Command, frozen=True):
    order_id: int
    line_no: int
    quantity: int


class UpdateLine(Command, frozen=True):
    quantity: int


class CreateListing(Command, frozen=True):
    portal: str
    external_id: str
    title: str | None = None
    id: str | None = None


class PartialListing(Command, frozen=True):
    portal: str


class UpdateListing(Command, frozen=True):
    title: str | None = None
    portal: str | msgspec.UnsetType = msgspec.UNSET


class CreateSlot(Command, frozen=True):
    id: str
    portal: str
    slot: int


def _day(day: int) -> datetime:
    return datetime(2026, 1, day, 12, 0)


# Ids are explicit so backends without id generation seed the same rows; the
# duplicate (amount, status, created_at) values make sort ties only the id breaks.
# Customers are lowercase: LIKE case-sensitivity is not pinned (sqlite folds ASCII).
SEED: tuple[CreateOrder, ...] = (
    CreateOrder(id=1, customer="alice", amount=30, status=OrderStatus.PAID, created_at=_day(3)),
    CreateOrder(id=2, customer="anna", amount=10, status=OrderStatus.PENDING, created_at=_day(1)),
    CreateOrder(
        id=3, customer="bob", amount=30, status=OrderStatus.PAID, created_at=_day(5), note="rush"
    ),
    CreateOrder(
        id=4, customer="carol", amount=20, status=OrderStatus.CANCELLED, created_at=_day(2)
    ),
    CreateOrder(
        id=5,
        customer="dave",
        amount=30,
        status=OrderStatus.PENDING,
        created_at=_day(4),
        note="gift",
    ),
    CreateOrder(id=6, customer="erin", amount=20, status=OrderStatus.PAID, created_at=_day(6)),
    CreateOrder(id=7, customer="frank", amount=10, status=OrderStatus.PAID, created_at=_day(3)),
    CreateOrder(
        id=8,
        customer="anne",
        amount=30,
        status=OrderStatus.CANCELLED,
        created_at=_day(1),
        note="rush",
    ),
)


def seed_rows() -> list[dict[str, Any]]:
    """Return the seed as plain field dicts, the input of :func:`oracle`."""
    return [
        {
            "id": row.id,
            "customer": row.customer,
            "amount": row.amount,
            "status": row.status,
            "created_at": row.created_at,
            "note": row.note,
        }
        for row in SEED
    ]


def _like_matches(value: str, pattern: str, flags: re.RegexFlag) -> bool:
    regex = "".join(
        ".*" if char == "%" else "." if char == "_" else re.escape(char) for char in pattern
    )
    return re.fullmatch(regex, value, flags) is not None


_PREDICATES: dict[FilterOp, Callable[[Any, Any], bool]] = {
    FilterOp.EQ: lambda value, expected: value == expected,
    FilterOp.NE: lambda value, expected: value != expected,
    FilterOp.GT: lambda value, expected: value > expected,
    FilterOp.GTE: lambda value, expected: value >= expected,
    FilterOp.LT: lambda value, expected: value < expected,
    FilterOp.LTE: lambda value, expected: value <= expected,
    FilterOp.IN: lambda value, expected: value in expected,
    FilterOp.LIKE: lambda value, expected: _like_matches(value, expected, re.NOFLAG),
    FilterOp.ILIKE: lambda value, expected: _like_matches(value, expected, re.IGNORECASE),
}


def _holds(row: dict[str, Any], spec: FilterSpec) -> bool:
    """SQL three-valued logic: a comparison against NULL is never true."""
    value = row[spec.field]
    if spec.op is FilterOp.IS_NULL:
        return value is None
    return value is not None and _PREDICATES[spec.op](value, spec.value)


def _matches(row: dict[str, Any], group: FilterGroup) -> bool:
    verdicts = [_holds(row, spec) for spec in group.filters]
    return any(verdicts) if group.op == "OR" else all(verdicts)


def oracle(
    rows: list[dict[str, Any]],
    filters: FilterGroup | None = None,
    sort: tuple[SortSpec, ...] = (),
) -> list[int]:
    """Return the ids *filters* select from *rows*, ordered by *sort* then id."""
    selected = [row for row in rows if filters is None or _matches(row, filters)]
    selected.sort(key=lambda row: row["id"])
    for spec in reversed(sort):
        selected.sort(key=lambda row: row[spec.field], reverse=spec.direction == "DESC")
    return [row["id"] for row in selected]


@dataclass(frozen=True)
class BackendCase:
    """One backend under the contract suite.

    Args:
        name: Backend name, used in test ids and skip reasons.
        repository_factory: Opens a fresh repository over a fresh empty store.
        model: The output model the repository is bound to.
        capabilities: Standard protocols the repository class declares.
        transactions: Whether ``unit_of_work`` really rolls back writes.
        unit_of_work: Builds a unit of work bound to the repository's store; ``None`` for
            a double with no unit of work.
        fail_commit: Arms a failure that surfaces from ``commit``, not the
            body. Called inside the unit of work after the first write.
        fixtures: Fixtures the backend's store needs while the repository is open.
        enforces_unique: Whether the store enforces the business key of a model that does
            not derive its id, with a UNIQUE constraint.
        refuses_unhashed_business_key: Whether the store refuses such a model when its
            repository is built, because it could not enforce the key.
        composite_keys: Whether the store holds a model whose primary key is composite,
            under the tuple of its key values.
    """

    name: str
    repository_factory: Callable[..., AbstractAsyncContextManager[Any]]
    model: type[AcmeContractOrder]
    capabilities: frozenset[type]
    transactions: bool
    unit_of_work: Callable[[Any], UnitOfWork] | None = None
    fail_commit: Callable[[Any], Awaitable[None]] | None = None
    fixtures: tuple[str, ...] = ()
    enforces_unique: bool = False
    refuses_unhashed_business_key: bool = False
    composite_keys: bool = False

    def open_unit_of_work(self, repository: Any) -> UnitOfWork:
        """Return a unit of work bound to *repository*'s store, or skip the test without one."""
        self.require_unit_of_work()
        assert self.unit_of_work is not None
        return self.unit_of_work(repository)

    def require_unit_of_work(self) -> None:
        """Skip the current test when the backend has no unit of work."""
        if self.unit_of_work is None:
            pytest.skip(f"{self.name} has no unit of work")


@asynccontextmanager
async def _sqlalchemy_repository(
    model: type[BaseModel] = AcmeContractOrder,
) -> AsyncIterator[SQLAlchemyRepository[Any, Any]]:
    compile_all(model)
    manager = open_session_manager_at()
    compiled = get_compiled(model)
    assert compiled is not None
    try:
        async with manager.engine.begin() as connection:
            await connection.run_sync(compiled.metadata.create_all)
        yield SQLAlchemyRepository(
            session_manager=manager,
            model=model,
            cursor_codec=CursorCodec(signing="ephemeral"),
        )
    finally:
        await manager.close()


@asynccontextmanager
async def _dynamodb_repository(
    model: type[BaseModel] = AcmeContractOrder,
) -> AsyncIterator[DynamoDBRepository[Any, Any]]:
    declaration = make(ModelDeclaration, model=model)
    key = declaration.id_attribute
    key_type = "S" if declaration.column_fields[key].python_type is str else "N"
    table_name = declaration.table_name
    client = moto_client("dynamodb")
    client.create_table(
        TableName=table_name,
        KeySchema=[{"AttributeName": key, "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": key, "AttributeType": key_type}],
        BillingMode="PAY_PER_REQUEST",
    )
    yield DynamoDBRepository(client=client, table_name=table_name, model=model)


@asynccontextmanager
async def _mongo_repository(
    model: type[BaseModel] = AcmeContractOrder,
) -> AsyncIterator[MongoRepository[Any, Any]]:
    collection = FakeMongoClient().collection(make(ModelDeclaration, model=model).table_name)
    yield MongoRepository(model, collection, cursor_codec=CursorCodec(signing="ephemeral"))


# Repository -> client for the transactional mongo case. A weak key keeps the
# mapping off the repository instance (nothing is set on src objects).
_MONGO_CLIENTS: weakref.WeakKeyDictionary[Any, FakeMongoClient] = weakref.WeakKeyDictionary()


def mongo_client_of(repository: Any) -> FakeMongoClient:
    """Return the client the mongo-transactional repository was opened on."""
    return _MONGO_CLIENTS[repository]


@asynccontextmanager
async def _mongo_transactional_repository(
    model: type[BaseModel] = AcmeContractOrder,
) -> AsyncIterator[MongoRepository[Any, Any]]:
    client = FakeMongoClient()
    collection = client.collection(make(ModelDeclaration, model=model).table_name)
    repository = MongoRepository(
        model,
        collection,
        session_provider=MongoSessions(cast(Any, client), store=DEFAULT_STORE),
        cursor_codec=CursorCodec(signing="ephemeral"),
    )
    _MONGO_CLIENTS[repository] = client
    yield repository


async def _fail_sqlalchemy_commit(repository: Any) -> None:
    """Leave a duplicate primary key pending so ``commit`` flushes it and fails."""
    session = repository.session_manager.active_session
    assert session is not None
    session.add(repository.create_object(SEED[1]))


async def _fail_mongo_commit(repository: Any) -> None:
    """Make the next ``commit_transaction`` raise. The fake does not restore state."""
    mongo_client_of(repository).commit_error = ConnectionError("commit lost")


@asynccontextmanager
async def _in_memory_repository(
    model: type[BaseModel] = AcmeContractOrder,
) -> AsyncIterator[InMemoryRepository[Any]]:
    yield InMemoryRepository(model)


CASES: tuple[BackendCase, ...] = (
    make(
        BackendCase,
        name="in-memory",
        repository_factory=_in_memory_repository,
        model=AcmeContractOrder,
        capabilities=STANDARD_CAPABILITIES[InMemoryRepository],
        transactions=False,
        enforces_unique=True,
        composite_keys=True,
    ),
    make(
        BackendCase,
        name="sqlalchemy",
        repository_factory=_sqlalchemy_repository,
        model=AcmeContractOrder,
        capabilities=STANDARD_CAPABILITIES[SQLAlchemyRepository],
        transactions=True,
        unit_of_work=lambda repository: SQLAlchemyUnitOfWork(repository.session_manager),
        fail_commit=_fail_sqlalchemy_commit,
        enforces_unique=True,
        composite_keys=True,
    ),
    make(
        BackendCase,
        name="dynamodb",
        repository_factory=_dynamodb_repository,
        model=AcmeContractOrder,
        capabilities=STANDARD_CAPABILITIES[DynamoDBRepository],
        transactions=False,
        unit_of_work=lambda _repository: DynamoDBUnitOfWork(),
        fixtures=("mocked_aws",),
        refuses_unhashed_business_key=True,
    ),
    make(
        BackendCase,
        name="mongo",
        repository_factory=_mongo_repository,
        model=AcmeContractOrder,
        capabilities=STANDARD_CAPABILITIES[MongoRepository],
        transactions=False,
        unit_of_work=lambda _repository: NoOpMongoUnitOfWork(),
    ),
    make(
        BackendCase,
        name="mongo-transactional",
        repository_factory=_mongo_transactional_repository,
        model=AcmeContractOrder,
        capabilities=STANDARD_CAPABILITIES[MongoRepository],
        transactions=True,
        unit_of_work=lambda repository: MongoUnitOfWork(
            cast(Any, mongo_client_of(repository)), store=DEFAULT_STORE
        ),
        fail_commit=_fail_mongo_commit,
    ),
)


def require(case: BackendCase, *capabilities: type) -> None:
    """Skip the current test unless *case* declares every capability."""
    missing = [proto.__name__ for proto in capabilities if proto not in case.capabilities]
    if missing:
        pytest.skip(f"{case.name} does not declare {', '.join(missing)}")


@pytest.fixture(params=CASES, ids=[case.name for case in CASES])
def case(request: pytest.FixtureRequest) -> BackendCase:
    return request.param


@pytest.fixture
def open_repository(
    case: BackendCase, request: pytest.FixtureRequest
) -> Callable[..., AbstractAsyncContextManager[Any]]:
    """Open a repository of a given model over a fresh empty store, as ``repository`` does."""
    for name in case.fixtures:
        request.getfixturevalue(name)
    return case.repository_factory


@pytest.fixture
async def repository(
    open_repository: Callable[..., AbstractAsyncContextManager[Any]],
) -> AsyncIterator[Any]:
    async with open_repository() as repo:
        yield repo


@pytest.fixture
async def seeded(case: BackendCase, repository: Any) -> Any:
    """The repository with :data:`SEED` persisted, one ``create`` per row."""
    for row in SEED:
        await repository.create(row)
    return repository


class OffsetRecord(BaseModel):
    __tablename__ = "contract_offset_records"

    id: int = ColumnField(primary_key=True)
    closed_at: datetime = ColumnField(DateTime(tz=True))
    opens_at: time = ColumnField()


class StampedRecord(BaseModel):
    __tablename__ = "contract_stamped_records"

    id: int = ColumnField(primary_key=True)
    label: str
    created_at: datetime | None = CreatedAtField()
    updated_at: datetime | None = UpdatedAtField()


class UuidRecord(BaseModel):
    __tablename__ = "contract_uuid_records"

    id: str = ColumnField(primary_key=True, server_default=ServerDefault.UUID4)
    optional_code: UUID | None = ColumnField(server_default=ServerDefault.UUID4)
    code: UUID = ColumnField(server_default=ServerDefault.UUID4)


@pytest.fixture
def stored_row() -> Callable[[Any, Any], Awaitable[Mapping[str, Any] | None]]:
    """Read each repository's physical data without its output conversion."""

    async def read(repository: Any, obj_id: Any) -> Mapping[str, Any] | None:
        if isinstance(repository, InMemoryRepository):
            raw = repository._store.get(repository._key.values_of(obj_id))
            return None if raw is None else msgspec.structs.asdict(raw)
        if isinstance(repository, MongoRepository):
            return await repository._collection.find_one({"_id": obj_id})
        if isinstance(repository, DynamoDBRepository):
            response = repository._client.get_item(
                TableName=repository._table_name, Key=repository._encode_key(obj_id)
            )
            item = response.get("Item")
            return None if item is None else repository._decode_item(item)
        compiled = get_compiled(repository.model, metadata=repository.session_manager.metadata)
        table = compiled.__table__
        keys = zip(table.primary_key.columns, repository._id_values(obj_id), strict=True)
        async with repository.session_manager.engine.connect() as connection:
            rows = await connection.execute(
                select(table).where(*(col == value for col, value in keys))
            )
            row = rows.mappings().one_or_none()
        return row

    return read


class RecordDetail(LoomStruct):
    amount: Annotated[int, msgspec.Meta(ge=0)]


class DetailedRecord(BaseModel):
    __tablename__ = "contract_detailed_records"

    item_id: int = ColumnField(primary_key=True)
    label: str
    detail: RecordDetail
    count: Annotated[int, msgspec.Meta(ge=0)] = 0
    projection: list[str] = ProjectionField(loader=LabelProjection(), profiles=("inspection",))


class DetailedCommand(LoomStruct, rename="camel", tag=True, omit_defaults=True):
    item_id: int
    label: str
    detail: RecordDetail
    count: int = 0


class DefaultCount(LoomStruct, omit_defaults=True):
    count: int = 0


class ArrayCommand(CreateOrder, array_like=True):
    pass


class CheckedRecord(BaseModel):
    __tablename__ = "contract_checked_records"

    id: int = ColumnField(primary_key=True)
    quantity: int

    def __post_init__(self) -> None:
        if self.quantity < 0:
            raise ValueError("quantity must be non-negative")


class GeneratedRecord(BaseModel):
    __tablename__ = "contract_generated_records"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    label: str
