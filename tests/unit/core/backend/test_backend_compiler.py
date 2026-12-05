from __future__ import annotations

from datetime import date, time
from decimal import Decimal
from enum import Enum
from functools import partial
from typing import Annotated, Any, Literal, Optional, cast

import pytest
from sqlalchemy import MetaData, inspect, literal, select
from sqlalchemy.dialects import postgresql
from sqlalchemy.exc import InvalidRequestError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload
from sqlalchemy.schema import CreateTable
from sqlalchemy.sql import Select

from loom.core.config import ConfigError
from loom.core.errors import InvalidType, InvalidUse, InvalidValue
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
from loom.core.model.types import Integer, Numeric, String
from loom.core.projection.loaders import CountLoader, ExistsLoader, JoinFieldsLoader
from loom.stores.sqlalchemy.core_model import CoreModel
from loom.stores.sqlalchemy.schema import (
    audited_tables,
    compile_all,
    compile_model,
    get_compiled,
    get_compiled_core,
    get_metadata,
    reset_registry,
    scoped_tables,
)
from loom.testing import make
from tests.unit.core._doubles import RECORD_EVENT_TABLE_ERROR, RecordEvent
from tests.unit.core.backend._doubles import Child, ChildEvent, OtherChild, Parent, ParentFactory
from tests.unit.core.backend.conftest import SeededRelations

pytestmark = pytest.mark.usefixtures("_clean_registry")

_TWO_LINK_TARGETS = (
    r"ParentRow\.children has targets \['children', 'other_children'\]"
    r" through 'child_links'"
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


class _ProjectionParent(BaseModel):
    __tablename__ = "test_projection_parent"
    id: int = ColumnField(primary_key=True, autoincrement=True)
    notes: list[dict[str, object]] = RelationField(
        foreign_key="test_projection_note.parent_id",
        cardinality=Cardinality.ONE_TO_MANY,
        on_delete=OnDelete.CASCADE,
        profiles=("with_details",),
    )
    has_notes: bool = ProjectionField(
        loader=ExistsLoader(model=lambda: _ProjectionNote),  # type: ignore[arg-type]
        profiles=("with_details",),
        default=False,
    )


class _ProjectionNote(BaseModel):
    __tablename__ = "test_projection_note"
    id: int = ColumnField(primary_key=True, autoincrement=True)
    parent_id: int = ColumnField(
        foreign_key="test_projection_parent.id", on_delete=OnDelete.CASCADE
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


class Node(BaseModel):
    __tablename__ = "nodes"
    __annotations__ = {"id": int, "parent_id": int | None, "parent": Optional["Node"]}
    id = ColumnField(primary_key=True)
    parent_id = ColumnField(foreign_key="nodes.id", nullable=True)
    parent = RelationField(foreign_key="parent_id", cardinality=Cardinality.MANY_TO_ONE)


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
    approver_id: int = ColumnField(Integer, foreign_key="scoped_customers.id")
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


class AccountReceipt(BaseModel, RowScoped):
    __tablename__ = "account_receipts"
    tenant: int = ScopedField(Integer, primary_key=True, scope="tenant", foreign_key="accounts.id")
    account: Account | None = RelationField(
        foreign_key="tenant", cardinality=Cardinality.MANY_TO_ONE
    )


class _AuditEntity(TimestampedModel):
    __tablename__ = "test_audit_entities"
    id: int = ColumnField(primary_key=True, autoincrement=True)
    name: str = ColumnField(length=80)


class _LegacyAuditEntity(BaseModel):
    __tablename__ = "test_legacy_audit_entities"
    id: int = ColumnField(primary_key=True, autoincrement=True)
    updated_at: str = ColumnField(server_onupdate="now", nullable=True)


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


class TestUndeclaredColumnTypes:
    @pytest.mark.parametrize(("model", "field"), [(_ShadedItem, "shade"), (_ModedItem, "mode")])
    def test_a_plain_enum_or_literal_without_a_column_type_is_refused(
        self, model: type, field: str
    ) -> None:
        with pytest.raises(
            ValueError, match=rf"{model.__name__}\.{field}: .*ColumnField\(String\(20\)\)"
        ):
            compile_all(model, metadata=MetaData())

    @pytest.mark.parametrize("model", [_PricedItem, _MaybePricedItem])
    def test_a_decimal_without_a_column_type_is_refused(self, model: type) -> None:
        metadata = MetaData()

        with pytest.raises(
            ValueError,
            match=rf"{model.__name__}\.price: .*"
            r"Annotated\[Decimal, Numeric\(precision=12, scale=2\)\]",
        ):
            compile_all(model, metadata=metadata)

    def test_a_decimal_compiles_to_its_declared_precision_and_scale(self) -> None:
        metadata = MetaData()

        compile_all(_DeclaredPriceItem, metadata=metadata)

        table = metadata.tables["test_declared_price_items"]
        ddl = str(CreateTable(table).compile(dialect=postgresql.dialect()))
        assert "annotated NUMERIC(20, 6) NOT NULL" in ddl
        assert "field NUMERIC(12, 2)," in ddl
        assert "unbounded NUMERIC NOT NULL" in ddl

    def test_a_declared_column_type_compiles(self) -> None:
        metadata = MetaData()

        compile_all(_DeclaredShadeItem, metadata=metadata)

        columns = metadata.tables["test_declared_shade_items"].c
        types = (str(columns.shade.type), str(columns.mode.type), str(columns.kind.type))
        assert types == ("VARCHAR(8)", "VARCHAR(1)", "VARCHAR(1)")
        assert columns.kind.nullable is True


class TestCompileModel:
    def test_refuses_a_model_without_its_own_table(self) -> None:
        with pytest.raises(InvalidType, match=RECORD_EVENT_TABLE_ERROR):
            compile_model(RecordEvent, metadata=MetaData())

    def test_invalid_audit_declaration_does_not_publish_row_scope(self) -> None:
        class InvalidAudit(BaseModel, RowScoped, Audited):
            __tablename__ = "invalid_audit"
            __audit_exclude__ = frozenset({"missing"})
            tenant: int = ScopedField(Integer, primary_key=True, scope="tenant")

        metadata = MetaData()

        with pytest.raises(ConfigError, match="excludes unknown columns"):
            compile_model(InvalidAudit, metadata=metadata)

        assert scoped_tables(metadata).names == frozenset()

    def test_columns_and_pk(self) -> None:
        sa_cls = cast(Any, compile_model(AcmeCompilerProduct))
        table = sa_cls.__table__
        assert sa_cls.__tablename__ == "test_products"
        assert {c.name for c in table.columns} >= {"id", "name", "price"}
        assert [c.name for c in table.primary_key.columns] == ["id"]

    def test_foreign_key_on_delete(self) -> None:
        compile_model(AcmeCompilerProduct)
        sa_cls = cast(Any, compile_model(_Review))
        fk = next(iter(sa_cls.__table__.c.product_id.foreign_keys))
        assert fk.column.table.name == "test_products"
        assert fk.ondelete == "CASCADE"

    def test_timestamped_model_does_not_emit_unset_defaults(self) -> None:
        sa_cls = cast(Any, compile_model(_AuditEntity))
        created = sa_cls.__table__.c.created_at
        updated = sa_cls.__table__.c.updated_at

        assert created.default is None
        assert updated.default is None
        assert created.server_default is not None
        assert updated.server_default is not None
        assert updated.onupdate is not None

    def test_server_onupdate_string_now_is_supported_for_backward_compatibility(self) -> None:
        sa_cls = cast(Any, compile_model(_LegacyAuditEntity))
        updated = sa_cls.__table__.c.updated_at
        assert updated.onupdate is not None

    def test_date_and_time_fields_compile_to_date_and_time_columns(self) -> None:
        sa_cls = cast(Any, compile_model(_Shift))

        ddl = str(CreateTable(sa_cls.__table__).compile(dialect=postgresql.dialect()))

        assert "day DATE NOT NULL" in ddl
        assert "starts_at TIME WITHOUT TIME ZONE NOT NULL" in ddl


class TestDottedTableName:
    def test_a_dotted_model_names_a_lake_table_and_is_no_sql_table(self) -> None:
        dotted = type(
            "Dotted",
            (BaseModel,),
            {"__tablename__": "sales.order", "__annotations__": {"id": int}},
        )

        with pytest.raises(
            InvalidValue, match=r"Dotted.*'sales\.order' is dotted.*storage\.tables"
        ):
            compile_model(dotted, metadata=MetaData())


class TestCompileAll:
    def test_batch_compile_and_relationships(self) -> None:
        compile_all(AcmeCompilerProduct, _Review)
        tables = set(get_metadata().tables.keys())
        assert {"test_products", "test_reviews"} <= tables

        sa_product = get_compiled(AcmeCompilerProduct)
        assert sa_product is not None
        assert hasattr(sa_product, "reviews")

    def test_idempotent(self) -> None:
        first = compile_model(AcmeCompilerProduct)
        second = compile_model(AcmeCompilerProduct)
        assert first is second

    def test_unknown_returns_none(self) -> None:
        assert get_compiled(AcmeCompilerProduct) is None

    def test_unrelated_batch_keeps_a_columns_only_mapping_staged(self) -> None:
        columns_only = compile_model(Child)

        compile_all(_Shift)

        assert get_compiled(Child) is columns_only
        assert get_compiled_core(Child) is None

    def test_an_explicit_batch_publishes_core_for_a_columns_only_model(self) -> None:
        compile_model(Child)

        compile_all(Child)

        assert get_compiled_core(Child) is not None

    def test_an_explicit_batch_publishes_core_for_a_staged_model_with_relations(
        self, parent_for: ParentFactory
    ) -> None:
        parent = parent_for("children.parent_id", list[Child])
        compile_model(parent)

        compile_all(parent)

        assert get_compiled_core(parent) is not None

    @pytest.mark.parametrize(
        "reenter_compilation",
        [
            pytest.param(partial(compile_all, OtherChild), id="compile-all"),
            pytest.param(partial(compile_model, OtherChild), id="compile-model"),
            pytest.param(reset_registry, id="reset"),
        ],
        indirect=True,
    )
    @pytest.mark.usefixtures("reenter_compilation")
    def test_rejects_reentrant_changes_to_the_same_metadata(self) -> None:
        with pytest.raises(InvalidUse, match="A compilation is already in progress"):
            compile_all(Child)


class TestResetRegistry:
    def test_clears_the_scope_index(self) -> None:
        compile_all(ScopedCustomer)

        reset_registry()

        assert scoped_tables().names == frozenset()

    def test_disposes_a_dependent_batch_before_its_target(self, parent_for: ParentFactory) -> None:
        child = compile_model(Child)
        parent_model = parent_for("children.parent_id")
        compile_all(parent_model)
        parent = get_compiled(parent_model)

        reset_registry()

        assert inspect(parent, raiseerr=False) is None
        assert inspect(child, raiseerr=False) is None


class TestCompilationRollback:
    def test_rolls_back_when_table_construction_fails(
        self, compilation_metadata: MetaData, parent_for: ParentFactory, mapped_classes: list[type]
    ) -> None:
        conflicting_parent = parent_for("children.parent_id")

        with pytest.raises(InvalidRequestError, match=r"Table 'parents' is already defined"):
            compile_all(
                ScopedCustomer,
                _Shift,
                OtherChild,
                Parent,
                conflicting_parent,
                metadata=compilation_metadata,
            )

        assert not mapped_classes
        self._assert_unpublished(compilation_metadata)

    def test_rolls_back_when_relation_validation_fails(
        self, compilation_metadata: MetaData, mapped_classes: list[type]
    ) -> None:

        with pytest.raises(InvalidType, match=r"Parent\.events targets ChildEvent"):
            compile_all(ScopedCustomer, _Shift, OtherChild, Parent, metadata=compilation_metadata)

        assert not mapped_classes
        self._assert_unpublished(compilation_metadata)

    @pytest.mark.filterwarnings("error::sqlalchemy.exc.SAWarning")
    def test_rolls_back_when_mapper_configuration_fails(
        self, compilation_metadata: MetaData, parent_for: ParentFactory, mapped_classes: list[type]
    ) -> None:
        rejected = parent_for("children.parent_id", back_populates="missing")

        with pytest.raises(InvalidRequestError, match=r"has no property 'missing'"):
            compile_all(ScopedCustomer, _Shift, OtherChild, rejected, metadata=compilation_metadata)

        assert len(mapped_classes) == 4
        assert all(inspect(mapped, raiseerr=False) is None for mapped in mapped_classes)
        self._assert_unpublished(compilation_metadata)

    def _assert_unpublished(self, metadata: MetaData) -> None:
        assert tuple(metadata.tables) == ("children",)
        assert get_compiled(Parent, metadata=metadata) is None
        assert get_compiled(OtherChild, metadata=metadata) is None
        assert get_compiled_core(_Shift, metadata=metadata) is None
        assert audited_tables(metadata) == {}
        assert scoped_tables(metadata).names == frozenset()

    def test_refused_target_is_unavailable_to_the_next_batch(
        self, refused_mapping_metadata: MetaData, parent_for: ParentFactory
    ) -> None:
        parent = parent_for("other_children.parent_id")

        with pytest.raises(
            InvalidType, match=r"ParentRow\.children cannot resolve 'other_children\.parent_id'"
        ):
            compile_all(parent, metadata=refused_mapping_metadata)

    async def test_a_batch_joins_after_refused_reentry(
        self,
        refused_reentry: MetaData,
        seeded_relations: SeededRelations,
        relation_session: AsyncSession,
        parent_for: ParentFactory,
    ) -> None:
        parent = parent_for("children.parent_id", list[Child])
        core, _ = await seeded_relations.seed(
            parent, [(parent, {"id": 5}), (Child, {"id": 17, "parent_id": 5})], _Shift
        )

        row = await core.fetch_one(relation_session, core.select())

        assert (
            set(refused_reentry.tables),
            get_compiled_core(_Shift).select().get_final_froms()[0].name,
            [child.id for child in row.children],
        ) == ({"children", "parents", "test_shifts"}, "test_shifts", [17])

    @pytest.mark.usefixtures("interrupt_mapping")
    def test_an_interrupted_mapping_can_be_retried(self) -> None:
        metadata = get_metadata()

        with pytest.raises(KeyboardInterrupt, match="mapping interrupted"):
            compile_all(_Shift, metadata=metadata)
        compile_all(_Shift, metadata=metadata)

        assert tuple(metadata.tables) == ("test_shifts",)

    def test_columns_only_mapping_can_be_completed_without_mutating_the_returned_class(
        self, parent_for: ParentFactory
    ) -> None:
        metadata = MetaData()
        parent = parent_for("children.parent_id")
        columns_only = compile_model(parent, metadata=metadata)

        compile_all(Child, metadata=metadata)

        mapped = cast(Any, get_compiled(parent, metadata=metadata))
        assert (
            hasattr(columns_only, "children"),
            hasattr(mapped, "children"),
            mapped.__table__ is columns_only.__table__,
        ) == (False, True, True)


class TestRelationCompilation:
    def test_collection_requires_the_named_column_to_reference_the_owner(
        self, parent_for: ParentFactory
    ) -> None:
        parent = parent_for("children.id", list[Child])

        with pytest.raises(
            InvalidType, match=r"ParentRow\.children needs children\.id to reference parents"
        ):
            compile_all(parent, metadata=MetaData())

    def test_refuses_a_relation_to_an_event_without_its_own_table(self) -> None:
        with pytest.raises(
            InvalidType, match=r"Parent\.events targets ChildEvent, which has no table of its own"
        ):
            compile_all(OtherChild, Parent, metadata=MetaData())

    @pytest.mark.parametrize(
        ("foreign_key", "children"),
        [
            pytest.param("parent_id", (OtherChild, Child), id="ambiguous"),
            pytest.param("missing_id", (OtherChild, Child), id="no-column-match"),
            pytest.param("parent_id", (Child,), id="single-column-match"),
        ],
    )
    def test_refuses_an_unqualified_foreign_key_without_an_annotation(
        self, parent_for: ParentFactory, foreign_key: str, children: tuple[type, ...]
    ) -> None:
        parent = parent_for(foreign_key)

        with pytest.raises(
            InvalidType, match=r"ParentRow\.children.*write table\.column or type the relation"
        ):
            compile_all(*children, parent, metadata=MetaData())

    @pytest.mark.parametrize(
        ("foreign_key", "children"),
        [
            pytest.param("children.parent_id", (OtherChild,), id="missing-table"),
            pytest.param("children.missing_id", (Child,), id="missing-column"),
        ],
    )
    def test_refuses_a_qualified_foreign_key_without_a_matching_column(
        self, parent_for: ParentFactory, foreign_key: str, children: tuple[type, ...]
    ) -> None:
        parent = parent_for(foreign_key)

        with pytest.raises(InvalidType, match=rf"ParentRow\.children.*'{foreign_key}'"):
            compile_all(*children, parent, metadata=MetaData())

    def test_refuses_a_pending_relation_whose_target_is_absent(
        self, parent_for: ParentFactory
    ) -> None:
        metadata = MetaData()
        compile_model(parent_for("parent_id", list[Child]), metadata=metadata)

        with pytest.raises(
            InvalidType,
            match=r"ParentRow\.children targets Child.*not compiled in this compilation",
        ):
            compile_all(OtherChild, metadata=metadata)

    @pytest.mark.parametrize(
        ("foreign_key", "match"),
        [
            pytest.param(
                "warehouse.other_children.parent_id",
                r"ParentRow\.children targets Child \(warehouse\.children\) but foreign key names "
                r"warehouse\.other_children",
                id="different-table",
            ),
            pytest.param(
                "missing_id",
                r"ParentRow\.children targets Child \(warehouse\.children\)"
                r".*no column 'missing_id'",
                id="missing-column",
            ),
        ],
    )
    def test_refuses_a_foreign_key_that_disagrees_with_the_annotated_target(
        self, parent_for: ParentFactory, foreign_key: str, match: str
    ) -> None:
        parent = parent_for(foreign_key, list[Child])

        with pytest.raises(InvalidType, match=match):
            compile_all(OtherChild, parent, metadata=MetaData(schema="warehouse"))

    @pytest.mark.parametrize(
        ("foreign_key", "schema", "annotation", "expected"),
        [
            pytest.param(
                "warehouse.children.parent_id",
                "warehouse",
                list[dict[str, object]],
                "warehouse.children",
                id="schema-qualified",
            ),
            pytest.param(
                "children.parent_id",
                "warehouse",
                list[dict[str, object]],
                "warehouse.children",
                id="default-schema",
            ),
            pytest.param("parent_id", None, list[Child], "children", id="annotated-target"),
        ],
    )
    def test_resolves_the_same_foreign_key_target_in_both_read_paths(
        self,
        parent_for: ParentFactory,
        foreign_key: str,
        schema: str | None,
        annotation: Any,
        expected: str,
    ) -> None:
        metadata = MetaData(schema=schema)
        parent = parent_for(foreign_key, annotation)

        compile_all(OtherChild, Child, parent, metadata=metadata)

        mapper = cast(Any, get_compiled(parent, metadata=metadata)).__mapper__
        (step,) = get_compiled_core(parent, metadata=metadata)._get_plan("default").relation_steps
        assert (
            mapper.relationships["children"].mapper.local_table.fullname,
            step.target_table.fullname,
        ) == (expected, expected)

    def test_both_read_paths_select_the_declared_column_when_two_foreign_keys_exist(
        self, parent_for: ParentFactory
    ) -> None:
        metadata = MetaData()
        parent = parent_for("parent_id", list[RequestedChild])

        compile_all(parent, metadata=metadata)

        mapper = cast(Any, get_compiled(parent, metadata=metadata)).__mapper__
        (step,) = get_compiled_core(parent, metadata=metadata)._get_plan("default").relation_steps
        assert (
            {remote.key for _, remote in mapper.relationships["children"].local_remote_pairs},
            step.join_columns[0][1].key,
        ) == ({"parent_id"}, "parent_id")

    def test_many_to_one_requires_an_owner_column_referencing_the_target(self) -> None:
        with pytest.raises(InvalidType, match=r"Receipt\.customer has no column declaring"):
            compile_all(Receipt, metadata=MetaData())

    def test_many_to_one_refuses_multiple_owner_columns_for_the_same_target(self) -> None:
        with pytest.raises(
            InvalidType,
            match=r"AmbiguousReceipt\.customer has multiple columns declaring foreign key "
            r"'customers\.id': \['alternate_id', 'customer_id'\]\. "
            r'use foreign_key="<column>"',
        ):
            compile_all(AmbiguousReceipt, metadata=MetaData())

    @pytest.mark.parametrize(
        "prior",
        [pytest.param((), id="one-batch"), pytest.param((ExtraTargetLink,), id="two-batches")],
    )
    def test_many_to_many_counts_declared_targets_before_they_are_compiled(
        self, parent_for: ParentFactory, prior: tuple[type, ...]
    ) -> None:
        metadata = MetaData()
        compile_all(*prior, metadata=metadata)
        parent = parent_for.many_to_many()

        with pytest.raises(
            InvalidType,
            match=_TWO_LINK_TARGETS,
        ):
            compile_all(ExtraTargetLink, parent, metadata=metadata)

    def test_many_to_many_refuses_two_foreign_keys_to_the_same_target(
        self, parent_for: ParentFactory
    ) -> None:
        parent = parent_for.many_to_many()

        with pytest.raises(
            InvalidType,
            match=r"ParentRow\.children has target columns \['alternate_id', 'child_id'\]",
        ):
            compile_all(AmbiguousChildLink, parent, metadata=MetaData())

    async def test_both_readers_follow_the_referenced_unique_owner_column(
        self, assignment_rows: CoreModel, relation_session: AsyncSession
    ) -> None:
        core = assignment_rows
        assignment = cast(Any, get_compiled(Assignment))

        orm_row = (
            await relation_session.scalars(
                select(assignment)
                .options(selectinload(assignment.items), selectinload(assignment.linked_items))
                .where(assignment.id == 1)
            )
        ).one()
        core_row = await core.fetch_one(relation_session, core.select().where(core.id == 1))

        expected = ([5], [5])
        assert (
            [item.id for item in orm_row.items],
            [item.id for item in orm_row.linked_items],
        ) == expected
        assert (
            [item.id for item in core_row.items],
            [item.id for item in core_row.linked_items],
        ) == expected

    async def test_many_to_one_keeps_equal_ids_in_their_own_tenant(
        self, relation_session: AsyncSession, relation_selects: list[Select]
    ) -> None:
        metadata = MetaData(schema="warehouse")
        compile_all(ScopedReceipt, metadata=metadata)
        receipt = cast(Any, get_compiled(ScopedReceipt, metadata=metadata))
        customer = cast(Any, get_compiled(ScopedCustomer, metadata=metadata))
        core = get_compiled_core(ScopedReceipt, metadata=metadata)
        await relation_session.run_sync(lambda session: metadata.create_all(session.connection()))
        relation_session.add_all(
            [
                customer(tenant=1, id=7),
                customer(tenant=2, id=7),
                receipt(tenant=1, customer_id=7),
                receipt(tenant=2, customer_id=7),
            ]
        )
        await relation_session.flush()

        orm_rows = await relation_session.scalars(
            select(receipt).options(selectinload(receipt.customer)).order_by(receipt.tenant)
        )
        relation_selects.clear()
        core_rows = await core.fetch_all(relation_session, core.select().order_by(core.tenant))

        expected = [(1, 1), (2, 2)]
        assert [(row.tenant, row.customer.tenant) for row in orm_rows] == expected
        assert [(row.tenant, row.customer.tenant) for row in core_rows] == expected
        _, customer_select = relation_selects
        predicate = customer_select.whereclause
        assert {column.key for column in getattr(cast(Any, predicate).left, "clauses", ())} == {
            "id",
            "tenant",
        }

    async def test_many_to_one_reads_each_explicit_owner_column(
        self, relation_session: AsyncSession
    ) -> None:
        metadata = MetaData()
        compile_all(Request, metadata=metadata)
        request = cast(Any, get_compiled(Request, metadata=metadata))
        customer = cast(Any, get_compiled(Customer, metadata=metadata))
        core = get_compiled_core(Request, metadata=metadata)
        await relation_session.run_sync(lambda session: metadata.create_all(session.connection()))
        relation_session.add_all(
            [customer(id=2), customer(id=5), request(id=1, requester_id=2, approver_id=5)]
        )
        await relation_session.flush()

        orm_row = (
            await relation_session.scalars(
                select(request).options(
                    selectinload(request.requester), selectinload(request.approver)
                )
            )
        ).one()
        (core_row,) = await core.fetch_all(relation_session, core.select())

        expected = (2, 5)
        assert (orm_row.requester.id, orm_row.approver.id) == expected
        assert (core_row.requester.id, core_row.approver.id) == expected

    @pytest.mark.parametrize(
        ("model", "message"),
        [
            pytest.param(
                RequestWithoutApproverColumn, r"has no owner column 'missing_id'", id="missing"
            ),
            pytest.param(
                RequestWithWrongApproverTable,
                r"owner column 'approver_id' must declare a foreign key to 'customers'",
                id="wrong-target-table",
            ),
            pytest.param(
                RequestWithMissingApproverTargetColumn,
                r"owner column 'approver_id' must declare a foreign key to 'customers'",
                id="missing-target-column",
            ),
            pytest.param(
                RequestWithoutApproverFK,
                r"owner column 'approver_id' must declare a foreign key "
                r"to 'customers'",
                id="no-foreign-key",
            ),
        ],
    )
    def test_many_to_one_refuses_an_invalid_explicit_owner_column(
        self, model: type, message: str
    ) -> None:
        with pytest.raises(InvalidType, match=message):
            compile_all(model, metadata=MetaData())

    @pytest.mark.parametrize(
        ("link", "match"),
        [
            pytest.param(ExtraTargetLink, _TWO_LINK_TARGETS, id="two-compiled-targets"),
            pytest.param(
                WrongOwnerLink,
                r"ParentRow\.children needs child_links\.owner_id to reference parents",
                id="wrong-owner",
            ),
            pytest.param(
                MissingTargetColumnLink,
                r"ParentRow\.children target table 'children' through 'child_links' "
                r"has no column 'missing_id'",
                id="missing-target-column",
            ),
        ],
    )
    def test_refuses_an_invalid_many_to_many_link(
        self, parent_for: ParentFactory, link: type, match: str
    ) -> None:
        with pytest.raises(InvalidType, match=match):
            compile_all(link, OtherChild, parent_for.many_to_many(), metadata=MetaData())

    def test_many_to_many_names_an_uncompiled_target(self, parent_for: ParentFactory) -> None:
        parent = parent_for.many_to_many(annotation=list[dict[str, object]])

        with pytest.raises(
            InvalidType,
            match=r"target table 'children' through 'child_links' is not compiled; "
            r"pass the target model",
        ):
            compile_all(ChildLink, parent, metadata=MetaData())

    def test_many_to_many_names_a_link_without_a_target_fk(self, parent_for: ParentFactory) -> None:
        parent = parent_for.many_to_many()

        with pytest.raises(InvalidType, match=r"declares no target foreign key on 'child_links'"):
            compile_all(OwnerOnlyLink, parent, metadata=MetaData())

    @pytest.mark.parametrize(
        ("foreign_key", "match"),
        [
            pytest.param(
                "missing_id",
                r"ParentRow\.children needs child_links\.missing_id to reference parents",
                id="missing-owner-column",
            ),
            pytest.param(
                "parents.owner_id",
                r"ParentRow\.children foreign key 'parents\.owner_id' "
                r"must name a column on 'child_links'",
                id="wrong-fk-table",
            ),
        ],
    )
    def test_many_to_many_refuses_an_invalid_owner_link(
        self, parent_for: ParentFactory, foreign_key: str, match: str
    ) -> None:
        parent = parent_for.many_to_many(foreign_key=foreign_key)

        with pytest.raises(InvalidType, match=match):
            compile_all(ChildLink, parent, metadata=MetaData())

    @pytest.mark.parametrize(
        ("annotation", "match"),
        [
            pytest.param(
                list[OtherChild],
                r"ParentRow\.children targets OtherChild, but 'child_links' links to 'children'",
                id="different-target",
            ),
            pytest.param(
                list[ChildEvent],
                r"ParentRow\.children targets ChildEvent, which has no table of its own",
                id="tableless-target",
            ),
        ],
    )
    def test_many_to_many_refuses_an_invalid_annotated_target(
        self, parent_for: ParentFactory, annotation: Any, match: str
    ) -> None:
        parent = parent_for.many_to_many(annotation=annotation)

        with pytest.raises(InvalidType, match=match):
            compile_all(ChildLink, Child, parent, metadata=MetaData())

    @pytest.mark.parametrize(
        ("secondary", "match"),
        [
            pytest.param(None, r"ParentRow\.children must declare secondary", id="no-secondary"),
            pytest.param(
                "child_links",
                r"ParentRow\.children cannot find secondary 'child_links'; "
                r"pass the association model",
                id="no-association-model",
            ),
        ],
    )
    def test_many_to_many_needs_its_association_model(
        self, parent_for: ParentFactory, secondary: str | None, match: str
    ) -> None:
        with pytest.raises(InvalidType, match=match):
            compile_all(parent_for.many_to_many(secondary=secondary), metadata=MetaData())

    def test_many_to_many_resolves_its_link_in_the_default_schema(
        self, parent_for: ParentFactory
    ) -> None:
        metadata = MetaData(schema="warehouse")
        parent = parent_for.many_to_many(foreign_key="warehouse.child_links.owner_id")

        compile_all(ChildLink, parent, metadata=metadata)

        mapper = cast(Any, get_compiled(parent, metadata=metadata)).__mapper__
        core = get_compiled_core(parent, metadata=metadata)
        (step,) = core._get_plan("default").relation_steps
        assert (
            mapper.relationships["children"].secondary.fullname,
            step.target_table.fullname,
        ) == ("warehouse.child_links", "warehouse.children")

    def test_projection_does_not_compile_the_tableless_event(self) -> None:
        compile_all(_FqRecordWithEventProjection)

        assert get_compiled(_FqNoteEvent) is None

    def test_sa_relationship_attached_to_mapper(self) -> None:
        compile_all(_FqRecord, _FqNote)
        sa_record = get_compiled(_FqRecord)
        assert sa_record is not None
        assert hasattr(sa_record, "notes")

    def test_notes_core_relation_step_compiled(self) -> None:
        compile_all(_FqRecord, _FqNote)
        core = get_compiled_core(_FqRecord)
        assert core is not None
        plan = core._get_plan("with_details")
        assert any(step.attr == "notes" for step in plan.relation_steps)

    def test_join_pair_contains_the_resolved_foreign_key(self) -> None:
        compile_all(_FqRecord, _FqNote)
        core = get_compiled_core(_FqRecord)
        assert core is not None
        plan = core._get_plan("with_details")
        notes_step = next(s for s in plan.relation_steps if s.attr == "notes")
        assert notes_step.join_columns[0][1].key == "record_id"

    def test_has_notes_uses_sql_path_in_default_profile(self) -> None:
        """In 'default' profile 'notes' is not loaded → SQL path (prefer_memory=False) expected."""
        compile_all(_FqRecord, _FqNote)
        core = get_compiled_core(_FqRecord)
        assert core is not None
        plan = core._get_plan("default")
        assert plan.projection_plan is not None
        all_steps = [s for level in plan.projection_plan.levels for s in level]
        has_notes_step = next((s for s in all_steps if s.name == "has_notes"), None)
        assert has_notes_step is not None
        assert has_notes_step.prefer_memory is False

    def test_has_notes_uses_memory_path_in_with_details_profile(self) -> None:
        """In 'with_details' profile 'notes' IS loaded → memory path expected."""
        compile_all(_FqRecord, _FqNote)
        core = get_compiled_core(_FqRecord)
        assert core is not None
        plan = core._get_plan("with_details")
        assert plan.projection_plan is not None
        all_steps = [s for level in plan.projection_plan.levels for s in level]
        has_notes_step = next((s for s in all_steps if s.name == "has_notes"), None)
        assert has_notes_step is not None
        assert has_notes_step.prefer_memory is True


class TestRelationProjections:
    @pytest.mark.parametrize("profile", ["with_items", "projection_only"], ids=["loaded", "sql"])
    async def test_counts_by_the_referenced_owner_column(
        self, assignment_rows: CoreModel, relation_session: AsyncSession, profile: str
    ) -> None:
        core = assignment_rows

        rows = await core.fetch_all(
            relation_session, core.select(profile).order_by(core.id), profile
        )

        assert [(row.id, row.item_count) for row in rows] == [(1, 1), (29, 0)]

    async def test_projects_target_fields_through_the_link(
        self,
        assignment_rows: CoreModel,
        relation_session: AsyncSession,
    ) -> None:
        core = assignment_rows
        profile = "projection_only"

        rows = await core.fetch_all(
            relation_session, core.select(profile).order_by(core.id), profile
        )

        assert [row.linked_fields for row in rows] == [[{"id": 5}], []]

    async def test_exists_follows_the_named_owner_column(
        self, seeded_relations: SeededRelations, relation_session: AsyncSession
    ) -> None:
        core, _ = await seeded_relations.seed(
            Request,
            [
                (Customer, {"id": 2}),
                (Customer, {"id": 5}),
                (Request, {"id": 1, "requester_id": 2, "approver_id": 5}),
            ],
        )
        profile = "projection_only"

        row = await core.fetch_one(relation_session, core.select(profile), profile)

        assert row.has_approver is True

    async def test_exists_compares_the_scope_pair(
        self, scoped_requests: tuple[CoreModel, Any, Any], relation_session: AsyncSession
    ) -> None:
        core, mapped, _ = scoped_requests
        relation_session.add(mapped(tenant=3, requester_id=2, approver_id=5))
        await relation_session.flush()
        profile = "projection_only"

        row = await core.fetch_one(
            relation_session, core.select(profile).where(core.tenant == 3), profile
        )

        assert row.has_approver is False


class TestRelationReads:
    _DETAILS_BY_OWNER = [(1, 5), (29, None)]
    _PARENT_ID = 2

    @pytest.mark.usefixtures("assignment_rows")
    async def test_orm_one_to_one_uses_the_referenced_unique_column(
        self, relation_session: AsyncSession
    ) -> None:
        mapped = cast(Any, get_compiled(Assignment))

        rows = (
            await relation_session.scalars(
                select(mapped).options(selectinload(mapped.detail)).order_by(mapped.id)
            )
        ).all()

        assert [(row.id, getattr(row.detail, "id", None)) for row in rows] == self._DETAILS_BY_OWNER

    async def test_core_one_to_one_uses_the_referenced_unique_column(
        self, assignment_rows: CoreModel, relation_session: AsyncSession
    ) -> None:
        core = assignment_rows

        rows = await core.fetch_all(relation_session, core.select().order_by(core.id))

        assert [(row.id, getattr(row.detail, "id", None)) for row in rows] == self._DETAILS_BY_OWNER

    async def test_a_self_link_uses_both_directed_joins(
        self, seeded_relations: SeededRelations, relation_session: AsyncSession
    ) -> None:
        _, mapped = await seeded_relations.seed(
            Topic,
            [(Topic, {"id": 1}), (Topic, {"id": 2}), (TopicLink, {"source_id": 1, "target_id": 2})],
            TopicLink,
        )

        row = (
            await relation_session.scalars(
                select(mapped).options(selectinload(mapped.links)).where(mapped.id == 1)
            )
        ).one()

        assert [linked.id for linked in row.links] == [2]

    async def test_core_matches_each_row_by_its_relation_key(
        self, assignment_rows: CoreModel, relation_session: AsyncSession
    ) -> None:
        core = assignment_rows
        stmt = (
            core.select().with_only_columns(literal(1).label("id"), core.code).order_by(core.code)
        )

        rows = await core.fetch_all(relation_session, stmt)

        assert [(row.code, [item.id for item in row.items]) for row in rows] == [
            (29, [5]),
            (40, []),
        ]

    async def test_orm_self_relation_reads_the_parent(
        self, node_rows: tuple[CoreModel, Any], relation_session: AsyncSession
    ) -> None:
        _, mapped = node_rows

        row = (
            await relation_session.scalars(
                select(mapped).options(selectinload(mapped.parent)).where(mapped.id == 1)
            )
        ).one()

        assert row.parent.id == self._PARENT_ID

    async def test_core_self_relation_reads_the_parent(
        self, node_rows: tuple[CoreModel, Any], relation_session: AsyncSession
    ) -> None:
        core, _ = node_rows

        row = await core.fetch_one(relation_session, core.select().where(core.id == 1))

        assert row.parent.id == self._PARENT_ID


class TestScopedRelationWrites:
    async def test_cross_scope_assignment_is_refused(
        self, scoped_requests: tuple[CoreModel, Any, Any], relation_session: AsyncSession
    ) -> None:
        _, mapped, customer = scoped_requests
        request = await relation_session.get(mapped, 1)
        approver = await relation_session.get(customer, (2, 5))
        request.approver = approver

        with pytest.raises(
            InvalidValue, match=r"ScopedRequest\.approver.*owner scope 1.*target scope 2"
        ):
            await relation_session.flush()

        stored = (
            await relation_session.execute(
                select(mapped.tenant, mapped.requester_id, mapped.approver_id).execution_options(
                    autoflush=False
                )
            )
        ).one()
        assert tuple(stored) == (1, 2, 5)

    async def test_same_scope_assignment_only_writes_the_approver(
        self, scoped_requests: tuple[CoreModel, Any, Any], relation_session: AsyncSession
    ) -> None:
        _, mapped, customer = scoped_requests
        request = await relation_session.get(mapped, 1)
        request.approver = await relation_session.get(customer, (1, 7))

        await relation_session.flush()

        stored = (
            await relation_session.execute(
                select(mapped.tenant, mapped.requester_id, mapped.approver_id)
            )
        ).one()
        assert tuple(stored) == (1, 2, 7)

    def test_scope_is_excluded_from_both_role_synchronization_pairs(
        self, scoped_requests: tuple[CoreModel, Any, Any]
    ) -> None:
        _, mapped, _ = scoped_requests

        relationships = mapped.__mapper__.relationships

        assert {
            name: {destination.key for _, destination in relationships[name].synchronize_pairs}
            for name in ("requester", "approver")
        } == {"requester": {"requester_id"}, "approver": {"approver_id"}}

    async def test_a_scope_only_relation_refuses_assignment_to_another_scope(
        self, seeded_relations: SeededRelations, relation_session: AsyncSession
    ) -> None:
        _, mapped = await seeded_relations.seed(
            AccountReceipt,
            [(Account, {"id": 1}), (Account, {"id": 2}), (AccountReceipt, {"tenant": 1})],
        )
        receipt = await relation_session.get(mapped, 1)
        other = await relation_session.get(get_compiled(Account), 2)

        with pytest.raises(
            InvalidValue, match=r"AccountReceipt\.account.*owner scope 1.*target scope 2"
        ):
            receipt.account = other
