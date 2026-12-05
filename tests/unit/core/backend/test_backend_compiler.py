from __future__ import annotations

from datetime import date, time
from decimal import Decimal
from enum import Enum
from typing import Annotated, Any, Literal, cast

import pytest
from sqlalchemy import MetaData
from sqlalchemy.dialects import postgresql
from sqlalchemy.schema import CreateTable

from loom.core.errors import InvalidType, InvalidValue
from loom.core.model import (
    BaseModel,
    Cardinality,
    ColumnField,
    OnDelete,
    ProjectionField,
    RelationField,
    TimestampedModel,
)
from loom.core.model.types import Numeric, String
from loom.core.projection.loaders import ExistsLoader
from loom.stores.sqlalchemy.schema import (
    compile_all,
    compile_model,
    get_compiled,
    get_compiled_core,
    get_metadata,
)
from loom.testing import make
from tests.unit.core._doubles import RECORD_EVENT_TABLE_ERROR, RecordEvent

pytestmark = pytest.mark.usefixtures("_clean_registry")


class AcmeCompilerProduct(BaseModel):
    __tablename__ = "test_products"
    id: int = ColumnField(primary_key=True, autoincrement=True)
    name: str = ColumnField(length=120)
    price: float = ColumnField()

    reviews: list[dict[str, object]] = RelationField(
        foreign_key="product_id",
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
        foreign_key="parent_id",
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


class TestFqForeignKeyOtmCompilation:
    """Compile one-to-many targets from annotations and foreign keys."""

    def test_refuses_a_relation_to_an_event_without_its_own_table(self) -> None:
        metadata = MetaData()

        with pytest.raises(
            InvalidType, match=r"Parent\.events targets ChildEvent, which has no table of its own"
        ):
            compile_all(OtherChild, Parent, metadata=metadata)

        assert get_compiled(ChildEvent, metadata=metadata) is None

    @pytest.mark.parametrize(
        ("foreign_key", "match"),
        [
            pytest.param(
                "parent_id",
                r"ParentRow\.children.*'parent_id'.*\['children', 'other_children'\]"
                r".*table\.column",
                id="ambiguous",
            ),
            pytest.param(
                "missing_id",
                r"ParentRow\.children.*'missing_id'.*candidates: \[\].*table\.column",
                id="no-column-match",
            ),
        ],
    )
    def test_refuses_an_unqualified_foreign_key_without_one_target(
        self, foreign_key: str, match: str
    ) -> None:
        parent = self.parent_for(foreign_key)

        with pytest.raises(InvalidType, match=match):
            compile_all(OtherChild, Child, parent, metadata=MetaData())

    def test_refuses_a_foreign_key_to_a_table_compiled_in_other_metadata(self) -> None:
        compile_model(Child, metadata=MetaData())
        parent = self.parent_for("children.parent_id")

        with pytest.raises(
            InvalidType, match=r"ParentRow\.children.*'children\.parent_id'.*candidates: \[\]"
        ):
            compile_all(OtherChild, parent, metadata=MetaData())

    def test_refuses_an_annotated_target_compiled_only_in_other_metadata(self) -> None:
        compile_model(Child, metadata=MetaData())
        metadata = MetaData()
        compile_model(self.parent_for("parent_id", list[Child]), metadata=metadata)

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
        self, foreign_key: str, match: str
    ) -> None:
        parent = self.parent_for(foreign_key, list[Child])

        with pytest.raises(InvalidType, match=match):
            compile_all(OtherChild, parent, metadata=MetaData(schema="warehouse"))

    @pytest.mark.parametrize(
        ("foreign_key", "schema", "children", "expected", "annotation"),
        [
            (
                "warehouse.children.parent_id",
                "warehouse",
                (OtherChild, Child),
                "warehouse.children",
                list[dict[str, object]],
            ),
            (
                "children.parent_id",
                "warehouse",
                (OtherChild, Child),
                "warehouse.children",
                list[dict[str, object]],
            ),
            ("parent_id", None, (Child,), "children", list[dict[str, object]]),
            ("parent_id", None, (OtherChild, Child), "children", list[Child]),
        ],
        ids=("schema-qualified", "default-schema", "single-column-match", "annotated-target"),
    )
    def test_resolves_the_same_foreign_key_target_in_both_read_paths(
        self,
        foreign_key: str,
        schema: str | None,
        children: tuple[type, ...],
        expected: str,
        annotation: Any,
    ) -> None:
        metadata = MetaData(schema=schema)
        parent = self.parent_for(foreign_key, annotation)

        compile_all(*children, parent, metadata=metadata)

        mapper = cast(Any, get_compiled(parent, metadata=metadata)).__mapper__
        core = get_compiled_core(parent, metadata=metadata)
        assert core is not None
        (step,) = core._get_plan("default").relation_steps
        assert (
            mapper.relationships["children"].mapper.local_table.fullname,
            step.target_table.fullname,
        ) == (expected, expected)

    @staticmethod
    def parent_for(foreign_key: str, annotation: Any = list[dict[str, object]]) -> type[BaseModel]:
        return type(
            "ParentRow",
            (BaseModel,),
            {
                "__tablename__": Parent.__tablename__,
                "__annotations__": {"id": int, "children": annotation},
                "id": ColumnField(primary_key=True),
                "children": RelationField(
                    foreign_key=foreign_key, cardinality=Cardinality.ONE_TO_MANY
                ),
            },
        )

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
