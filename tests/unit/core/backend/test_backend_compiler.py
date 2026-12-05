from __future__ import annotations

from datetime import date, time
from decimal import Decimal
from enum import Enum
from typing import Annotated, Any, Literal, cast

import pytest
from sqlalchemy import MetaData
from sqlalchemy.dialects import postgresql
from sqlalchemy.schema import CreateTable

from loom.core.config import ConfigError
from loom.core.errors import InvalidType, InvalidValue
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
    compile_all,
    compile_model,
    get_compiled,
    get_compiled_core,
    get_metadata,
    scoped_tables,
)
from loom.testing import make
from tests.unit.core._doubles import RECORD_EVENT_TABLE_ERROR, RecordEvent
from tests.unit.core.backend.conftest import Child, ChildEvent, OtherChild, Parent, ParentFactory

pytestmark = pytest.mark.usefixtures("_clean_registry")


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


class ChildLink(BaseModel):
    __tablename__ = "child_links"
    id: int = ColumnField(primary_key=True)
    owner_id: int = ColumnField(foreign_key="parents.id")
    child_id: int = ColumnField(foreign_key="children.id")


class ExtraTargetLink(ChildLink):
    __tablename__ = ChildLink.__tablename__
    alternate_id: int = ColumnField(foreign_key="other_children.id")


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


class CustomerReceipt(Receipt):
    __tablename__ = Receipt.__tablename__
    customer_id: int = ColumnField(foreign_key="customers.id")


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


class TestCompilationRollback:
    def test_refused_batch_does_not_register_its_parent(self, refused_batch: MetaData) -> None:
        assert get_compiled(Parent, metadata=refused_batch) is None

    def test_refused_batch_keeps_only_previous_tables(self, refused_batch: MetaData) -> None:
        assert tuple(refused_batch.tables) == ("children",)

    def test_previous_mapper_still_works(self, refused_batch: MetaData) -> None:
        child = cast(Any, get_compiled(Child, metadata=refused_batch))

        assert child(id=17).id == 17

    def test_unrelated_core_can_compile_after_a_refusal(self, refused_batch: MetaData) -> None:
        compile_all(_Shift, metadata=refused_batch)

        core = get_compiled_core(_Shift, metadata=refused_batch)
        assert core.select().get_final_froms()[0].name == "test_shifts"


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

    def test_many_to_one_matches_an_owner_foreign_key_in_the_default_schema(self) -> None:
        metadata = MetaData(schema="warehouse")

        compile_all(CustomerReceipt, metadata=metadata)

        core = get_compiled_core(CustomerReceipt, metadata=metadata)
        (step,) = core._get_plan("default").relation_steps
        assert (step.target_table.fullname, step.fk_col, step.pk_col) == (
            "warehouse.customers",
            "customer_id",
            "id",
        )

    @pytest.mark.parametrize(
        ("link", "foreign_key", "annotation", "secondary", "match"),
        [
            pytest.param(
                ChildLink,
                "owner_id",
                list[OtherChild],
                "child_links",
                r"children.*OtherChild.*children",
                id="typed-target-disagrees",
            ),
            pytest.param(
                ExtraTargetLink,
                "owner_id",
                list[Child],
                "child_links",
                r"children.*\['children', 'other_children'\].*one target",
                id="two-targets",
            ),
            pytest.param(
                WrongOwnerLink,
                "owner_id",
                list[Child],
                "child_links",
                r"children.*owner_id.*parents",
                id="wrong-owner",
            ),
            pytest.param(
                ChildLink,
                "missing_id",
                list[Child],
                "child_links",
                r"children.*missing_id.*parents",
                id="missing-owner-column",
            ),
            pytest.param(
                ChildLink,
                "parents.owner_id",
                list[Child],
                "child_links",
                r"children.*parents.owner_id.*child_links",
                id="wrong-fk-table",
            ),
            pytest.param(
                ChildLink,
                "owner_id",
                list[ChildEvent],
                "child_links",
                r"children targets ChildEvent, which has no table of its own",
                id="tableless-target",
            ),
            pytest.param(
                MissingTargetColumnLink,
                "owner_id",
                list[Child],
                "child_links",
                r"children.*no target",
                id="missing-target-column",
            ),
            pytest.param(
                ChildLink,
                "owner_id",
                list[Child],
                None,
                r"children.*declare secondary",
                id="missing-secondary",
            ),
        ],
    )
    def test_refuses_an_invalid_many_to_many_link(
        self,
        parent_for: ParentFactory,
        link: type,
        foreign_key: str,
        annotation: Any,
        secondary: str | None,
        match: str,
    ) -> None:
        parent = parent_for(
            foreign_key, annotation, cardinality=Cardinality.MANY_TO_MANY, secondary=secondary
        )

        with pytest.raises(InvalidType, match=match):
            compile_all(link, Child, OtherChild, parent, metadata=MetaData())

    def test_many_to_many_needs_its_association_model(self, parent_for: ParentFactory) -> None:
        parent = parent_for(
            "owner_id",
            list[Child],
            cardinality=Cardinality.MANY_TO_MANY,
            secondary="child_links",
        )

        with pytest.raises(
            InvalidType, match=r"children.*'child_links'.*pass the association model"
        ):
            compile_all(parent, metadata=MetaData())

    def test_many_to_many_resolves_its_link_in_the_default_schema(
        self, parent_for: ParentFactory
    ) -> None:
        metadata = MetaData(schema="warehouse")
        parent = parent_for(
            "warehouse.child_links.owner_id",
            list[Child],
            cardinality=Cardinality.MANY_TO_MANY,
            secondary="child_links",
        )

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
