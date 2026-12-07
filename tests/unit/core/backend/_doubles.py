"""Models and factories shared by the backend compiler tests."""

from __future__ import annotations

from datetime import date, datetime, time
from decimal import Decimal
from enum import Enum
from typing import TYPE_CHECKING, Annotated, Any, Literal, Optional, cast
from uuid import UUID

import msgspec
from sqlalchemy import text

from loom.core.model import (
    Audited,
    BaseModel,
    Cardinality,
    ColumnField,
    OnDelete,
    ProjectionField,
    RelationField,
    RowScoped,
    ScopedField,
    TimestampedModel,
)
from loom.core.model.keys import BusinessKey, KeyHash
from loom.core.model.types import Integer, Numeric, String
from loom.core.projection.loaders import CountLoader, ExistsLoader, JoinFieldsLoader
from loom.stores.sqlalchemy.schema import compile_all, get_compiled, get_metadata
from loom.testing import make

if TYPE_CHECKING:
    from sqlalchemy import MetaData
    from sqlalchemy.ext.asyncio import AsyncSession


class Child(BaseModel):
    __tablename__ = "children"
    id: int = ColumnField(primary_key=True)
    parent_id: int = ColumnField(foreign_key="parents.id")


class ChildEvent(Child):
    pass


class OtherChild(Child):
    __tablename__ = "other_children"


class Parent(BaseModel):
    __tablename__ = "parents"
    id: int = ColumnField(primary_key=True)
    events: list[ChildEvent] = RelationField(
        foreign_key="children.parent_id", cardinality=Cardinality.ONE_TO_MANY
    )


class ParentFactory:
    def many_to_many(
        self,
        *,
        foreign_key: str = "owner_id",
        annotation: Any = list[Child],
        secondary: str | None = "child_links",
    ) -> type[BaseModel]:
        return self(
            foreign_key, annotation, cardinality=Cardinality.MANY_TO_MANY, secondary=secondary
        )

    def __call__(
        self,
        foreign_key: str,
        annotation: Any = list[dict[str, object]],
        *,
        cardinality: Cardinality = Cardinality.ONE_TO_MANY,
        secondary: str | None = None,
        back_populates: str | None = None,
    ) -> type[BaseModel]:
        return type(
            "ParentRow",
            (BaseModel,),
            {
                "__tablename__": Parent.__tablename__,
                "__annotations__": {"id": int, "children": annotation},
                "id": ColumnField(primary_key=True),
                "children": RelationField(
                    foreign_key=foreign_key,
                    cardinality=cardinality,
                    secondary=secondary,
                    back_populates=back_populates,
                ),
            },
        )


class AcmeCompilerProduct(BaseModel):
    __tablename__ = "test_products"
    id: int = ColumnField(primary_key=True, autoincrement=True)
    name: str = ColumnField(length=120)
    price: float = ColumnField()

    reviews: list[dict[str, object]] = RelationField(
        foreign_key="test_reviews.product_id",
        cardinality=Cardinality.ONE_TO_MANY,
        on_delete=OnDelete.CASCADE,
        profiles=("with_details",),
        depends_on=("test_reviews:product_id",),
    )


class _Review(BaseModel):
    __tablename__ = "test_reviews"
    id: int = ColumnField(primary_key=True, autoincrement=True)
    product_id: int = ColumnField(foreign_key="test_products.id", on_delete=OnDelete.CASCADE)
    comment: str = ColumnField(length=255)


class ReciprocalOwner(BaseModel):
    __tablename__ = "reciprocal_owners"
    id: int = ColumnField(primary_key=True, foreign_key="reciprocal_children.id")
    children: list[dict[str, object]] = RelationField(
        foreign_key="reciprocal_children.id",
        cardinality=Cardinality.ONE_TO_MANY,
        back_populates="owner",
    )


class ReciprocalChild(BaseModel):
    __tablename__ = "reciprocal_children"
    id: int = ColumnField(primary_key=True, foreign_key="reciprocal_owners.id")
    owner: ReciprocalOwner | None = RelationField(
        foreign_key="id", cardinality=Cardinality.MANY_TO_ONE, back_populates="children"
    )


class _FqNote(BaseModel):
    """Child model whose FK column is 'record_id'."""

    __tablename__ = "fq_test_notes"
    id: int = ColumnField(primary_key=True, autoincrement=True)
    record_id: int = ColumnField(foreign_key="fq_test_records.id", on_delete=OnDelete.CASCADE)


class _FqNoteEvent(_FqNote):
    pass


class _FqRecord(BaseModel):
    """Parent model with ONE_TO_MANY relation declared via fully-qualified FK 'table.column'."""

    __tablename__ = "fq_test_records"
    id: int = ColumnField(primary_key=True, autoincrement=True)
    title: str = ColumnField(length=120)
    notes: list[_FqNote] = RelationField(
        foreign_key="fq_test_notes.record_id",
        cardinality=Cardinality.ONE_TO_MANY,
        on_delete=OnDelete.CASCADE,
        profiles=("with_details",),
    )
    has_notes: bool = ProjectionField(
        loader=ExistsLoader(model=_FqNote),
        profiles=("default", "with_details"),
        default=False,
    )


class _FqRecordWithEventProjection(_FqRecord):
    __tablename__ = _FqRecord.__tablename__
    has_event_notes: bool = ProjectionField(
        loader=make(ExistsLoader, model=_FqNoteEvent, via="notes"),
        default=False,
    )


class RequestedChild(Child):
    __tablename__ = "requested_children"
    approver_id: int = ColumnField(foreign_key="parents.id")


class OwnerOnlyLink(BaseModel):
    __tablename__ = "child_links"
    id: int = ColumnField(primary_key=True)
    owner_id: int = ColumnField(foreign_key="parents.id")


class ChildLink(OwnerOnlyLink):
    __tablename__ = OwnerOnlyLink.__tablename__
    child_id: int = ColumnField(foreign_key="children.id")


class ExtraTargetLink(ChildLink):
    __tablename__ = ChildLink.__tablename__
    alternate_id: int = ColumnField(foreign_key="other_children.id")


class AmbiguousChildLink(ChildLink):
    __tablename__ = ChildLink.__tablename__
    alternate_id: int = ColumnField(foreign_key="children.id")


class WrongOwnerLink(ChildLink):
    __tablename__ = ChildLink.__tablename__
    owner_id: int = ColumnField(foreign_key="other_children.id")


class MissingTargetColumnLink(ChildLink):
    __tablename__ = ChildLink.__tablename__
    child_id: int = ColumnField(foreign_key="children.missing_id")


class Customer(BaseModel):
    __tablename__ = "customers"
    id: int = ColumnField(primary_key=True)
    alternate_id: int | None = ColumnField(unique=True, nullable=True)


class Receipt(BaseModel):
    __tablename__ = "receipts"
    id: int = ColumnField(primary_key=True)
    customer: Customer | None = RelationField(
        foreign_key="customers.id", cardinality=Cardinality.MANY_TO_ONE
    )


class AmbiguousReceipt(Receipt):
    __tablename__ = Receipt.__tablename__
    customer_id: int = ColumnField(foreign_key="customers.id")
    alternate_id: int = ColumnField(foreign_key="customers.id")


class AssignedItem(BaseModel):
    __tablename__ = "assigned_items"
    id: int = ColumnField(primary_key=True)
    owner_code: int | None = ColumnField(foreign_key="assignments.code", nullable=True)


class AssignedDetail(BaseModel):
    __tablename__ = "assigned_details"
    id: int = ColumnField(primary_key=True)
    owner_code: int = ColumnField(foreign_key="assignments.code", unique=True)


class Assignment(BaseModel):
    __tablename__ = "assignments"
    id: int = ColumnField(primary_key=True)
    code: int = ColumnField(unique=True)
    detail: AssignedDetail | None = RelationField(
        foreign_key="assigned_details.owner_code", cardinality=Cardinality.ONE_TO_ONE
    )
    items: list[AssignedItem] = RelationField(
        foreign_key="assigned_items.owner_code",
        cardinality=Cardinality.ONE_TO_MANY,
        profiles=("default", "with_items"),
        default=[],
    )
    linked_items: list[AssignedItem] = RelationField(
        foreign_key="owner_code",
        cardinality=Cardinality.MANY_TO_MANY,
        secondary="assignment_links",
    )

    item_count: int = ProjectionField(
        loader=make(CountLoader, model=AssignedItem, via="items"),
        profiles=("with_items", "projection_only"),
        default=0,
    )
    linked_fields: list[dict[str, int]] = ProjectionField(
        loader=make(
            JoinFieldsLoader, model=AssignedItem, via="linked_items", value_columns=("id",)
        ),
        profiles=("projection_only",),
        default=[],
    )


class AssignmentPatch(msgspec.Struct, omit_defaults=True):
    code: int
    detail: AssignedDetail | None | msgspec.UnsetType = msgspec.UNSET
    items: list[AssignedItem] | msgspec.UnsetType = msgspec.UNSET


class Node(BaseModel):
    __tablename__ = "nodes"
    __annotations__ = {
        "id": int,
        "parent_id": int | None,
        "parent": Optional["Node"],
        "has_parent": bool,
    }
    id = ColumnField(primary_key=True)
    parent_id = ColumnField(foreign_key="nodes.id", nullable=True)
    parent = RelationField(foreign_key="parent_id", cardinality=Cardinality.MANY_TO_ONE)
    has_parent = ProjectionField(
        loader=make(ExistsLoader, model=lambda: Node, via="parent"),
        profiles=("projection_only",),
        default=False,
    )


class Topic(BaseModel):
    __tablename__ = "topics"
    id: int = ColumnField(primary_key=True)
    links: list[Any] = RelationField(
        foreign_key="source_id", cardinality=Cardinality.MANY_TO_MANY, secondary="topic_links"
    )


class TopicLink(BaseModel):
    __tablename__ = "topic_links"
    source_id: int = ColumnField(primary_key=True, foreign_key="topics.id")
    target_id: int = ColumnField(primary_key=True, foreign_key="topics.id")


class AssignmentLink(BaseModel):
    __tablename__ = "assignment_links"
    id: int = ColumnField(primary_key=True)
    owner_code: int = ColumnField(foreign_key="assignments.code")
    item_id: int = ColumnField(foreign_key="assigned_items.id")


class Request(BaseModel):
    __tablename__ = "requests"
    id: int = ColumnField(primary_key=True)
    requester_id: int = ColumnField(foreign_key="customers.id")
    approver_id: int = ColumnField(foreign_key="customers.id")
    requester: Customer | None = RelationField(
        foreign_key="requester_id", cardinality=Cardinality.MANY_TO_ONE
    )
    approver: Customer | None = RelationField(
        foreign_key="approver_id", cardinality=Cardinality.MANY_TO_ONE
    )

    has_approver: bool = ProjectionField(
        loader=make(ExistsLoader, model=Customer, via="approver"),
        profiles=("projection_only",),
        default=False,
    )


class RequestWithWrongApproverTable(Request):
    __tablename__ = Request.__tablename__
    approver_id: int = ColumnField(foreign_key="requests.id")


class RequestWithMissingApproverTargetColumn(Request):
    __tablename__ = Request.__tablename__
    approver_id: int = ColumnField(foreign_key="customers.missing_id")


class RequestWithoutApproverFK(Request):
    __tablename__ = Request.__tablename__
    approver_id: int = ColumnField()


class RequestByAlternateApprover(Request):
    __tablename__ = Request.__tablename__
    approver_id: int = ColumnField(foreign_key="customers.alternate_id")


class RequestWithoutApproverColumn(Request):
    __tablename__ = Request.__tablename__
    approver: Customer | None = RelationField(
        foreign_key="missing_id", cardinality=Cardinality.MANY_TO_ONE
    )


class ScopedCustomer(BaseModel, RowScoped, Audited):
    __tablename__ = "scoped_customers"
    tenant: int = ScopedField(Integer, primary_key=True, scope="tenant")
    id: int = ColumnField(Integer, primary_key=True)


class ScopedReceipt(BaseModel, RowScoped):
    __tablename__ = "scoped_receipts"
    tenant: int = ScopedField(Integer, primary_key=True, scope="tenant")
    customer_id: int = ColumnField(Integer, foreign_key="scoped_customers.id")
    customer: ScopedCustomer | None = RelationField(
        foreign_key="scoped_customers.id", cardinality=Cardinality.MANY_TO_ONE
    )


class ScopedRequest(BaseModel, RowScoped):
    __tablename__ = "scoped_requests"
    tenant: int = ScopedField(Integer, primary_key=True, scope="tenant")
    requester_id: int = ColumnField(Integer, foreign_key="scoped_customers.id")
    approver_id: int | None = ColumnField(Integer, foreign_key="scoped_customers.id", nullable=True)
    requester: ScopedCustomer | None = RelationField(
        foreign_key="requester_id", cardinality=Cardinality.MANY_TO_ONE
    )
    approver: ScopedCustomer | None = RelationField(
        foreign_key="approver_id", cardinality=Cardinality.MANY_TO_ONE
    )
    has_approver: bool = ProjectionField(
        loader=make(ExistsLoader, model=ScopedCustomer, via="approver"),
        profiles=("projection_only",),
        default=False,
    )


class Account(BaseModel):
    __tablename__ = "accounts"
    id: int = ColumnField(Integer, primary_key=True)
    receipts: list[dict[str, object]] = RelationField(
        foreign_key="account_receipts.tenant", cardinality=Cardinality.ONE_TO_MANY
    )


class AccountReceipt(BaseModel, RowScoped):
    __tablename__ = "account_receipts"
    tenant: int = ScopedField(Integer, primary_key=True, scope="tenant", foreign_key="accounts.id")
    account: Account | None = RelationField(
        foreign_key="tenant", cardinality=Cardinality.MANY_TO_ONE
    )


class ScopedGroup(BaseModel, RowScoped):
    __tablename__ = "scoped_groups"
    tenant: int = ScopedField(Integer, primary_key=True, scope="tenant")
    code: int = ColumnField(Integer)
    __unique__ = (("tenant", "code"),)
    links: list[dict] = RelationField(
        foreign_key="scoped_memberships.group_code", cardinality=Cardinality.ONE_TO_MANY
    )
    members: list[ScopedCustomer] = RelationField(
        foreign_key="group_code",
        cardinality=Cardinality.MANY_TO_MANY,
        secondary="scoped_memberships",
    )


class ScopedMembership(BaseModel, RowScoped):
    __tablename__ = "scoped_memberships"
    tenant: int = ScopedField(Integer, primary_key=True, scope="tenant")
    group_code: int = ColumnField(Integer, primary_key=True, foreign_key="scoped_groups.code")
    customer_id: int = ColumnField(Integer, primary_key=True, foreign_key="scoped_customers.id")


class Group(BaseModel):
    __tablename__ = "groups"
    id: int = ColumnField(Integer, primary_key=True)
    members: list[ScopedCustomer] = RelationField(
        foreign_key="group_id",
        cardinality=Cardinality.MANY_TO_MANY,
        secondary="group_memberships",
        default=[],
    )


class GroupMembership(BaseModel, RowScoped):
    __tablename__ = "group_memberships"
    tenant: int = ScopedField(Integer, primary_key=True, scope="tenant")
    group_id: int = ColumnField(Integer, primary_key=True, foreign_key="groups.id")
    customer_id: int = ColumnField(Integer, primary_key=True, foreign_key="scoped_customers.id")


class _AuditEntity(TimestampedModel):
    __tablename__ = "test_audit_entities"
    id: int = ColumnField(primary_key=True, autoincrement=True)
    name: str = ColumnField(length=80)


class _LegacyAuditEntity(BaseModel):
    __tablename__ = "test_legacy_audit_entities"
    id: int = ColumnField(primary_key=True, autoincrement=True)
    updated_at: datetime = ColumnField(server_onupdate="now", nullable=True)


class _Shift(BaseModel):
    __tablename__ = "test_shifts"
    id: int = ColumnField(primary_key=True, autoincrement=True)
    day: date = ColumnField()
    starts_at: time = ColumnField()


class AcmeCompilerShade(Enum):
    DARK = "dark"


class _ShadedItem(BaseModel):
    __tablename__ = "test_shaded_items"
    shade: AcmeCompilerShade
    id: int = ColumnField(primary_key=True, autoincrement=True)


class _ModedItem(BaseModel):
    __tablename__ = "test_moded_items"
    id: int = ColumnField(primary_key=True, autoincrement=True)
    mode: Literal["a", "b"] | None = ColumnField(nullable=True, default=None)


class _DeclaredShadeItem(BaseModel):
    __tablename__ = "test_declared_shade_items"
    id: int = ColumnField(primary_key=True, autoincrement=True)
    shade: AcmeCompilerShade = ColumnField(String(8))
    mode: Annotated[Literal["a", "b"], String(1)] | None = None
    kind: Annotated[Literal["a", "b"], String(1)] | None = ColumnField(nullable=True)


class _PricedItem(BaseModel):
    __tablename__ = "test_priced_items"
    price: Decimal
    id: int = ColumnField(primary_key=True, autoincrement=True)


class _MaybePricedItem(BaseModel):
    __tablename__ = "test_maybe_priced_items"
    id: int = ColumnField(primary_key=True, autoincrement=True)
    price: Decimal | None = None


class _DeclaredPriceItem(BaseModel):
    __tablename__ = "test_declared_price_items"
    annotated: Annotated[Decimal, Numeric(precision=20, scale=6)]
    id: int = ColumnField(primary_key=True, autoincrement=True)
    field: Decimal | None = ColumnField(Numeric(precision=12, scale=2), nullable=True)
    unbounded: Annotated[Decimal, Numeric()] = Decimal("0")


class RequestCreator:
    def __init__(self) -> None:
        self.commands: list[Request] = []

    def __call__(self, row: Request, _: int) -> Request:
        self.commands.append(row)
        return row


class TaggedRequest(msgspec.Struct, tag="request", tag_field="kind", rename="camel"):
    id: int
    requester_id: int
    approver_id: int


class GroupUpdate(msgspec.Struct):
    links: Any


class RequestUpdate(msgspec.Struct):
    approver: Any


class ArrayCommand(msgspec.Struct, array_like=True):
    code: int


class TaggedRelationUpdate(msgspec.Struct, tag="replace", tag_field="order_parts"):
    amount: int


class TaggedOrderUpdate(
    msgspec.Struct, tag="order-update", tag_field="order_code", rename="camel", omit_defaults=True
):
    order_code: int = 10


class OrderPart(BaseModel):
    __tablename__ = "write_order_parts"
    id: int = ColumnField(primary_key=True)
    order_id: int = ColumnField(foreign_key="write_orders.id")


class WriteOrder(BaseModel, tag=99, tag_field="order_code", forbid_unknown_fields=True):
    __tablename__ = "write_orders"
    id: int = ColumnField(primary_key=True)
    order_code: int = ColumnField(default=17)
    amount: int = ColumnField(default=10)
    order_parts: list[OrderPart] = RelationField(
        foreign_key="write_order_parts.order_id", cardinality=Cardinality.ONE_TO_MANY
    )


class WriteListing(BaseModel):
    __tablename__ = "write_listings"
    __business_key__ = BusinessKey("code")
    id: str = ColumnField(
        primary_key=True, derived=KeyHash.uuid5(UUID("00000000-0000-0000-0000-000000000001"))
    )
    code: str = ColumnField()


class SeededRelations:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def seed(
        self,
        model: type,
        rows: list[tuple[type, dict[str, Any]]],
        *other_models: type,
        metadata: MetaData | None = None,
    ) -> None:
        metadata = metadata if metadata is not None else get_metadata()
        compile_all(model, *other_models, metadata=metadata)
        async with self.session.begin():
            await self.session.run_sync(lambda session: metadata.create_all(session.connection()))
            await self.session.execute(text("PRAGMA defer_foreign_keys = ON"))
            for row_model, columns in rows:
                mapped = cast(Any, get_compiled(row_model, metadata=metadata))
                await self.session.execute(mapped.__table__.insert().values(columns))
