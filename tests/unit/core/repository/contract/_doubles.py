"""Shared capability declarations for repository contract cases."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from datetime import datetime, time
from enum import StrEnum
from typing import Annotated, Any
from uuid import UUID

import msgspec
import pytest

from loom.core.command import Command, Patch
from loom.core.model import (
    BaseModel,
    BusinessKey,
    ColumnField,
    ColumnType,
    CreatedAtField,
    DateTime,
    KeyHash,
    LoomStruct,
    ProjectionField,
    ServerDefault,
    String,
    UpdatedAtField,
)
from loom.core.model.types import ColumnKind
from loom.core.stores.repository.registration import RepositoryCapabilities
from loom.core.stores.uow.abc import UnitOfWork
from loom.stores.dynamodb.repository import DynamoDBRepository
from loom.stores.mongo.repository import MongoRepository
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository
from loom.testing import make
from loom.testing.in_memory import InMemoryRepository

STANDARD_CAPABILITIES = {
    backend: frozenset(make(RepositoryCapabilities, repository_type=backend).standard_protocols())
    for backend in (InMemoryRepository, SQLAlchemyRepository, DynamoDBRepository, MongoRepository)
}


class LabelProjection:
    def load_from_object(self, obj: object, context: object) -> list[str]:
        del obj, context
        return ["projected"]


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
    make(
        CreateOrder, id=1, customer="alice", amount=30, status=OrderStatus.PAID, created_at=_day(3)
    ),
    make(
        CreateOrder,
        id=2,
        customer="anna",
        amount=10,
        status=OrderStatus.PENDING,
        created_at=_day(1),
    ),
    make(
        CreateOrder,
        id=3,
        customer="bob",
        amount=30,
        status=OrderStatus.PAID,
        created_at=_day(5),
        note="rush",
    ),
    make(
        CreateOrder,
        id=4,
        customer="carol",
        amount=20,
        status=OrderStatus.CANCELLED,
        created_at=_day(2),
    ),
    make(
        CreateOrder,
        id=5,
        customer="dave",
        amount=30,
        status=OrderStatus.PENDING,
        created_at=_day(4),
        note="gift",
    ),
    make(
        CreateOrder, id=6, customer="erin", amount=20, status=OrderStatus.PAID, created_at=_day(6)
    ),
    make(
        CreateOrder, id=7, customer="frank", amount=10, status=OrderStatus.PAID, created_at=_day(3)
    ),
    make(
        CreateOrder,
        id=8,
        customer="anne",
        amount=30,
        status=OrderStatus.CANCELLED,
        created_at=_day(1),
        note="rush",
    ),
)


class OffsetRecord(BaseModel):
    __tablename__ = "contract_offset_records"

    id: int = ColumnField(primary_key=True)
    closed_at: datetime = ColumnField(DateTime(tz=True))
    opens_at: time = ColumnField()
    zoned_at: time | None = ColumnField(
        ColumnType(ColumnKind.TIME, kwargs=(("timezone", True),)), default=None
    )


class StampedRecord(BaseModel):
    __tablename__ = "contract_stamped_records"

    id: int = ColumnField(primary_key=True)
    label: str
    created_at: datetime | None = CreatedAtField()
    updated_at: datetime | None = UpdatedAtField()


class CreatedOnlyRecord(BaseModel):
    __tablename__ = "contract_created_only_records"

    id: int = ColumnField(primary_key=True)
    label: str
    created_at: datetime = ColumnField(
        ColumnType(ColumnKind.DATETIME), server_default=ServerDefault.NOW
    )


class UpdateOnlyRecord(BaseModel):
    __tablename__ = "contract_update_only_records"

    id: int = ColumnField(primary_key=True)
    label: str
    touched_at: datetime | None = ColumnField(server_onupdate="NOW", default=None)


class UuidRecord(BaseModel):
    __tablename__ = "contract_uuid_records"

    id: str = ColumnField(primary_key=True, server_default=ServerDefault.UUID4)
    label: str = "first"
    optional_code: UUID | None = ColumnField(server_default=ServerDefault.UUID4)
    code: UUID = ColumnField(server_default=ServerDefault.UUID4)


class NativeUuidRecord(BaseModel):
    __tablename__ = "contract_native_uuid_records"

    id: UUID = ColumnField(primary_key=True, server_default=ServerDefault.UUID4)
    label: str = "first"


class ObjectIdRecord(BaseModel):
    __tablename__ = "contract_object_id_records"

    id: str = ColumnField(primary_key=True, server_default=ServerDefault.OBJECT_ID)


class CountDetail(LoomStruct, tag="count"):
    count: int


class AmountDetail(LoomStruct, tag="amount"):
    amount: Annotated[int, msgspec.Meta(ge=0)]


class TaggedDetailRecord(BaseModel):
    __tablename__ = "contract_tagged_detail_records"

    id: int = ColumnField(primary_key=True)
    detail: CountDetail | AmountDetail


class RecordDetail(LoomStruct):
    amount: Annotated[int, msgspec.Meta(ge=0)]


class DetailedRecord(BaseModel):
    __tablename__ = "contract_detailed_records"

    item_id: int = ColumnField(primary_key=True)
    label: str
    detail: RecordDetail
    count: Annotated[int, msgspec.Meta(ge=0)] = 0
    projection: list[str] = ProjectionField(
        loader=LabelProjection(), profiles=("inspection",), default=["fallback"]
    )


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
        enforces_unique: Whether the store enforces the business key of a model that does
            not derive its id, with a UNIQUE constraint.
        refuses_unhashed_business_key: Whether the store refuses such a model when its
            repository is built, because it could not enforce the key.
        generates_integer_keys: Whether the store supports generated integer primary keys.
        rejects_write_on_readback_failure: Whether failed output validation undoes the write.
        composite_keys: Whether the store holds a model whose primary key is composite,
            under the tuple of its key values.
        accepts_clock: Whether the repository factory accepts a client clock.
    """

    name: str
    repository_factory: Callable[..., AbstractAsyncContextManager[Any]]
    model: type[AcmeContractOrder]
    capabilities: frozenset[type]
    transactions: bool
    unit_of_work: Callable[[Any], UnitOfWork] | None = None
    fail_commit: Callable[[Any], Awaitable[None]] | None = None
    enforces_unique: bool = False
    refuses_unhashed_business_key: bool = False
    composite_keys: bool = False
    generates_integer_keys: bool = False
    rejects_write_on_readback_failure: bool = False
    joins_caller_transaction: bool = False
    keeps_datetime_offsets: bool = True
    supports_object_id: bool = False
    accepts_clock: bool = False

    def require(self, *capabilities: type) -> None:
        """Skip the current test unless this case declares every capability."""
        missing = [proto.__name__ for proto in capabilities if proto not in self.capabilities]
        if missing:
            pytest.skip(f"{self.name} does not declare {', '.join(missing)}")

    def require_unique_business_keys(self) -> None:
        """Skip when this backend cannot enforce a business key under a random id."""
        if not self.enforces_unique:
            pytest.skip(f"{self.name} does not enforce a business key under a random id")

    def open_unit_of_work(self, repository: Any) -> UnitOfWork:
        """Return a unit of work bound to *repository*'s store, or skip the test without one."""
        self.require_unit_of_work()
        assert self.unit_of_work is not None
        return self.unit_of_work(repository)

    def require_unit_of_work(self) -> None:
        """Skip the current test when the backend has no unit of work."""
        if self.unit_of_work is None:
            pytest.skip(f"{self.name} has no unit of work")
