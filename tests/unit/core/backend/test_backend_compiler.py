from __future__ import annotations

from datetime import date, time
from decimal import Decimal
from enum import Enum
from functools import partial
from typing import Annotated, Any, Literal, cast

import pytest
from sqlalchemy import MetaData, create_engine, inspect, select
from sqlalchemy.dialects import postgresql
from sqlalchemy.exc import InvalidRequestError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Session, selectinload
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
from loom.core.projection.loaders import ExistsLoader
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
    owner_code: int = ColumnField(foreign_key="assignments.code")


class Assignment(BaseModel):
    __tablename__ = "assignments"
    id: int = ColumnField(primary_key=True)
    code: int = ColumnField(unique=True)
    items: list[AssignedItem] = RelationField(
        foreign_key="assigned_items.owner_code", cardinality=Cardinality.ONE_TO_MANY
    )
    linked_items: list[AssignedItem] = RelationField(
        foreign_key="owner_code",
        cardinality=Cardinality.MANY_TO_MANY,
        secondary="assignment_links",
    )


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
        child = cast(Any, get_compiled(Child, metadata=compilation_metadata))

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
        self._assert_retry_joins(compilation_metadata, child, parent_for)

    def test_rolls_back_when_relation_validation_fails(
        self, compilation_metadata: MetaData, parent_for: ParentFactory, mapped_classes: list[type]
    ) -> None:
        child = cast(Any, get_compiled(Child, metadata=compilation_metadata))

        with pytest.raises(InvalidType, match=r"Parent\.events targets ChildEvent"):
            compile_all(ScopedCustomer, _Shift, OtherChild, Parent, metadata=compilation_metadata)

        assert not mapped_classes
        self._assert_retry_joins(compilation_metadata, child, parent_for)

    @pytest.mark.filterwarnings("error::sqlalchemy.exc.SAWarning")
    def test_rolls_back_when_mapper_configuration_fails(
        self, compilation_metadata: MetaData, parent_for: ParentFactory, mapped_classes: list[type]
    ) -> None:
        rejected = parent_for("children.parent_id", back_populates="missing")
        child = cast(Any, get_compiled(Child, metadata=compilation_metadata))

        with pytest.raises(InvalidRequestError, match=r"has no property 'missing'"):
            compile_all(ScopedCustomer, _Shift, OtherChild, rejected, metadata=compilation_metadata)

        assert len(mapped_classes) == 4
        assert all(inspect(mapped, raiseerr=False) is None for mapped in mapped_classes)
        self._assert_retry_joins(compilation_metadata, child, parent_for)

    def _assert_retry_joins(
        self, metadata: MetaData, child: Any, parent_for: ParentFactory
    ) -> None:
        assert tuple(metadata.tables) == ("children",)
        assert get_compiled(Parent, metadata=metadata) is None
        assert get_compiled(OtherChild, metadata=metadata) is None
        assert get_compiled_core(_Shift, metadata=metadata) is None
        assert audited_tables(metadata) == {}
        assert scoped_tables(metadata).names == frozenset()
        with pytest.raises(
            InvalidType, match=r"ParentRow\.children cannot resolve 'other_children\.parent_id'"
        ):
            compile_all(parent_for("other_children.parent_id"), metadata=metadata)

        parent = parent_for("children.parent_id")
        compile_all(parent, _Shift, metadata=metadata)
        mapped = cast(Any, get_compiled(parent, metadata=metadata))
        engine = create_engine("sqlite://")
        try:
            metadata.create_all(engine)
            with Session(engine) as session:
                session.add_all((mapped(id=5), child(id=17, parent_id=5)))
                session.flush()
                joined_ids = session.scalars(
                    select(child.id).select_from(mapped).join(mapped.children)
                ).all()
        finally:
            engine.dispose()

        core = get_compiled_core(_Shift, metadata=metadata)
        assert set(metadata.tables) == {"children", "parents", "test_shifts"}
        assert core.select().get_final_froms()[0].name == "test_shifts"
        assert joined_ids == [17]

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
            step.fk_col,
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
        self, relation_session: AsyncSession
    ) -> None:
        metadata = MetaData()
        compile_all(Assignment, AssignmentLink, metadata=metadata)
        assignment = cast(Any, get_compiled(Assignment, metadata=metadata))
        item = cast(Any, get_compiled(AssignedItem, metadata=metadata))
        link = cast(Any, get_compiled(AssignmentLink, metadata=metadata))
        core = get_compiled_core(Assignment, metadata=metadata)
        await relation_session.run_sync(lambda session: metadata.create_all(session.connection()))
        relation_session.add_all(
            [
                assignment(id=1, code=29),
                item(id=5, owner_code=29),
                link(id=2, owner_code=29, item_id=5),
            ]
        )
        await relation_session.flush()

        orm_row = (
            await relation_session.scalars(
                select(assignment).options(
                    selectinload(assignment.items), selectinload(assignment.linked_items)
                )
            )
        ).one()
        (core_row,) = await core.fetch_all(relation_session, core.select())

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
        assert "(warehouse.scoped_customers.id, warehouse.scoped_customers.tenant) IN" in str(
            customer_select.whereclause
        )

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

    def test_fk_col_is_bare_column_name(self) -> None:
        """CoreRelationStep.fk_col must be 'record_id', not 'fq_test_notes.record_id'."""
        compile_all(_FqRecord, _FqNote)
        core = get_compiled_core(_FqRecord)
        assert core is not None
        plan = core._get_plan("with_details")
        notes_step = next(s for s in plan.relation_steps if s.attr == "notes")
        assert "." not in notes_step.fk_col
        assert notes_step.fk_col == "record_id"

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
