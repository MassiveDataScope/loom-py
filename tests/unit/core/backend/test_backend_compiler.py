from __future__ import annotations

from collections.abc import Callable
from functools import partial
from operator import imul
from typing import Any, cast

import pytest
from sqlalchemy import MetaData, inspect, literal, select, text
from sqlalchemy.dialects import postgresql
from sqlalchemy.exc import IntegrityError, InvalidRequestError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload
from sqlalchemy.schema import CreateTable
from sqlalchemy.sql import Select

from loom.core.config import ConfigError
from loom.core.errors import InvalidType, InvalidUse, InvalidValue
from loom.core.model import (
    Audited,
    BaseModel,
    RowScoped,
    ScopedField,
)
from loom.core.model.types import Integer
from loom.stores.sqlalchemy.core_model import CoreModel
from loom.stores.sqlalchemy.relations import RelationResolver
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository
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
from tests.unit.core.backend import _doubles

pytestmark = pytest.mark.usefixtures("_clean_registry")

_TWO_LINK_TARGETS = (
    r"ParentRow\.children has targets \['children', 'other_children'\]"
    r" through 'child_links'"
)
_ACCOUNT_SCOPE_ONLY = r"Account\.receipts.*defined by the row's scope"
_RECEIPT_SCOPE_ONLY = r"AccountReceipt\.account.*defined by the row's scope"
_SCOPED_MEMBERS_READ_ONLY = r"ScopedGroup\.members.*write ScopedMembership rows instead"


class TestUndeclaredColumnTypes:
    @pytest.mark.parametrize(
        ("model", "field"), [(_doubles._ShadedItem, "shade"), (_doubles._ModedItem, "mode")]
    )
    def test_a_plain_enum_or_literal_without_a_column_type_is_refused(
        self, model: type, field: str
    ) -> None:
        with pytest.raises(
            ValueError, match=rf"{model.__name__}\.{field}: .*ColumnField\(String\(20\)\)"
        ):
            compile_all(model, metadata=MetaData())

    @pytest.mark.parametrize("model", [_doubles._PricedItem, _doubles._MaybePricedItem])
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

        compile_all(_doubles._DeclaredPriceItem, metadata=metadata)

        table = metadata.tables["test_declared_price_items"]
        ddl = str(CreateTable(table).compile(dialect=postgresql.dialect()))
        assert "annotated NUMERIC(20, 6) NOT NULL" in ddl
        assert "field NUMERIC(12, 2)," in ddl
        assert "unbounded NUMERIC NOT NULL" in ddl

    def test_a_declared_column_type_compiles(self) -> None:
        metadata = MetaData()

        compile_all(_doubles._DeclaredShadeItem, metadata=metadata)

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
        sa_cls = cast(Any, compile_model(_doubles.AcmeCompilerProduct))
        table = sa_cls.__table__
        assert sa_cls.__tablename__ == "test_products"
        assert {c.name for c in table.columns} >= {"id", "name", "price"}
        assert [c.name for c in table.primary_key.columns] == ["id"]

    def test_foreign_key_on_delete(self) -> None:
        compile_model(_doubles.AcmeCompilerProduct)
        sa_cls = cast(Any, compile_model(_doubles._Review))
        fk = next(iter(sa_cls.__table__.c.product_id.foreign_keys))
        assert fk.column.table.name == "test_products"
        assert fk.ondelete == "CASCADE"

    def test_timestamped_model_does_not_emit_unset_defaults(self) -> None:
        sa_cls = cast(Any, compile_model(_doubles._AuditEntity))
        created = sa_cls.__table__.c.created_at
        updated = sa_cls.__table__.c.updated_at

        assert created.default is None
        assert updated.default is None
        assert created.server_default is not None
        assert updated.server_default is not None
        assert updated.onupdate is not None

    def test_server_onupdate_string_now_is_supported_for_backward_compatibility(self) -> None:
        sa_cls = cast(Any, compile_model(_doubles._LegacyAuditEntity))
        updated = sa_cls.__table__.c.updated_at
        assert updated.onupdate is not None

    def test_date_and_time_fields_compile_to_date_and_time_columns(self) -> None:
        sa_cls = cast(Any, compile_model(_doubles._Shift))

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
        compile_all(_doubles.AcmeCompilerProduct, _doubles._Review)
        tables = set(get_metadata().tables.keys())
        assert {"test_products", "test_reviews"} <= tables

        sa_product = get_compiled(_doubles.AcmeCompilerProduct)
        assert sa_product is not None
        assert hasattr(sa_product, "reviews")

    def test_idempotent(self) -> None:
        first = compile_model(_doubles.AcmeCompilerProduct)
        second = compile_model(_doubles.AcmeCompilerProduct)
        assert first is second

    def test_unknown_returns_none(self) -> None:
        assert get_compiled(_doubles.AcmeCompilerProduct) is None

    def test_unrelated_batch_keeps_a_columns_only_mapping_staged(self) -> None:
        columns_only = compile_model(_doubles.Child)

        compile_all(_doubles._Shift)

        assert get_compiled(_doubles.Child) is columns_only
        assert get_compiled_core(_doubles.Child) is None

    def test_an_explicit_batch_publishes_core_for_a_columns_only_model(self) -> None:
        compile_model(_doubles.Child)

        compile_all(_doubles.Child)

        assert get_compiled_core(_doubles.Child) is not None

    def test_an_explicit_batch_publishes_core_for_a_staged_model_with_relations(
        self, parent_for: _doubles.ParentFactory
    ) -> None:
        parent = parent_for("children.parent_id", list[_doubles.Child])
        compile_model(parent)

        compile_all(parent)

        assert get_compiled_core(parent) is not None

    @pytest.mark.parametrize(
        "reenter_compilation",
        [
            pytest.param(partial(compile_all, _doubles.OtherChild), id="compile-all"),
            pytest.param(partial(compile_model, _doubles.OtherChild), id="compile-model"),
            pytest.param(reset_registry, id="reset"),
        ],
        indirect=True,
    )
    @pytest.mark.usefixtures("reenter_compilation")
    def test_rejects_reentrant_changes_to_the_same_metadata(self) -> None:
        with pytest.raises(InvalidUse, match="A compilation is already in progress"):
            compile_all(_doubles.Child)


class TestResetRegistry:
    def test_clears_the_scope_index(self) -> None:
        compile_all(_doubles.ScopedCustomer)

        reset_registry()

        assert scoped_tables().names == frozenset()

    def test_disposes_a_dependent_batch_before_its_target(
        self, parent_for: _doubles.ParentFactory
    ) -> None:
        child = compile_model(_doubles.Child)
        parent_model = parent_for("children.parent_id")
        compile_all(parent_model)
        parent = get_compiled(parent_model)

        reset_registry()

        assert inspect(parent, raiseerr=False) is None
        assert inspect(child, raiseerr=False) is None


class TestCompilationRollback:
    _MODELS = (_doubles.ScopedCustomer, _doubles._Shift, _doubles.OtherChild)

    def test_rolls_back_when_table_construction_fails(
        self,
        compilation_metadata: MetaData,
        parent_for: _doubles.ParentFactory,
        mapped_classes: list[type],
    ) -> None:
        conflicting_parent = parent_for("children.parent_id")

        with pytest.raises(InvalidRequestError, match=r"Table 'parents' is already defined"):
            compile_all(
                *self._MODELS,
                _doubles.Parent,
                conflicting_parent,
                metadata=compilation_metadata,
            )

        assert not mapped_classes
        self._assert_unpublished(compilation_metadata)

    def test_rolls_back_when_relation_validation_fails(
        self, compilation_metadata: MetaData, mapped_classes: list[type]
    ) -> None:

        with pytest.raises(InvalidType, match=r"Parent\.events targets ChildEvent"):
            compile_all(
                *self._MODELS,
                _doubles.Parent,
                metadata=compilation_metadata,
            )

        assert not mapped_classes
        self._assert_unpublished(compilation_metadata)

    @pytest.mark.filterwarnings("error::sqlalchemy.exc.SAWarning")
    def test_rolls_back_when_mapper_configuration_fails(
        self,
        compilation_metadata: MetaData,
        parent_for: _doubles.ParentFactory,
        mapped_classes: list[type],
    ) -> None:
        rejected = parent_for("children.parent_id", back_populates="missing")

        with pytest.raises(InvalidRequestError, match=r"has no property 'missing'"):
            compile_all(
                *self._MODELS,
                rejected,
                metadata=compilation_metadata,
            )

        assert len(mapped_classes) == 4
        assert all(inspect(mapped, raiseerr=False) is None for mapped in mapped_classes)
        self._assert_unpublished(compilation_metadata)

    def _assert_unpublished(self, metadata: MetaData) -> None:
        assert tuple(metadata.tables) == ("children",)
        assert get_compiled(_doubles.Parent, metadata=metadata) is None
        assert get_compiled(_doubles.OtherChild, metadata=metadata) is None
        assert get_compiled_core(_doubles._Shift, metadata=metadata) is None
        assert audited_tables(metadata) == {}
        assert scoped_tables(metadata).names == frozenset()

    def test_refused_target_is_unavailable_to_the_next_batch(
        self, refused_mapping_metadata: MetaData, parent_for: _doubles.ParentFactory
    ) -> None:
        parent = parent_for("other_children.parent_id")

        with pytest.raises(
            InvalidType, match=r"ParentRow\.children cannot resolve 'other_children\.parent_id'"
        ):
            compile_all(parent, metadata=refused_mapping_metadata)

    async def test_a_batch_joins_after_refused_reentry(
        self,
        refused_reentry: MetaData,
        seeded_relations: _doubles.SeededRelations,
        relation_session: AsyncSession,
        parent_for: _doubles.ParentFactory,
    ) -> None:
        parent = parent_for("children.parent_id", list[_doubles.Child])
        await seeded_relations.seed(
            parent,
            [(parent, {"id": 5}), (_doubles.Child, {"id": 17, "parent_id": 5})],
            _doubles._Shift,
        )
        core = get_compiled_core(parent)

        row = await core.fetch_one(relation_session, core.select())

        assert (
            set(refused_reentry.tables),
            get_compiled_core(_doubles._Shift).select().get_final_froms()[0].name,
            [child.id for child in row.children],
        ) == ({"children", "parents", "test_shifts"}, "test_shifts", [17])

    @pytest.mark.usefixtures("interrupt_mapping")
    def test_an_interrupted_mapping_can_be_retried(self) -> None:
        metadata = get_metadata()

        with pytest.raises(KeyboardInterrupt, match="mapping interrupted"):
            compile_all(_doubles._Shift, metadata=metadata)
        compile_all(_doubles._Shift, metadata=metadata)

        assert tuple(metadata.tables) == ("test_shifts",)

    def test_columns_only_mapping_can_be_completed_without_mutating_the_returned_class(
        self, parent_for: _doubles.ParentFactory
    ) -> None:
        metadata = MetaData()
        parent = parent_for("children.parent_id")
        columns_only = compile_model(parent, metadata=metadata)

        compile_all(_doubles.Child, metadata=metadata)

        mapped = cast(Any, get_compiled(parent, metadata=metadata))
        assert (
            hasattr(columns_only, "children"),
            hasattr(mapped, "children"),
            mapped.__table__ is columns_only.__table__,
            get_compiled_core(parent, metadata=metadata) is not None,
        ) == (False, True, True, True)


class TestRelationCompilation:
    def test_uses_the_declared_column_when_two_constraints_share_a_foreign_key(
        self, approver_relations: tuple[RelationResolver, ...]
    ) -> None:
        assert [resolver.step().join_columns[0][1].key for resolver in approver_relations] == [
            "id",
            "alternate_id",
        ]

    def test_collection_requires_the_named_column_to_reference_the_owner(
        self, parent_for: _doubles.ParentFactory
    ) -> None:
        parent = parent_for("children.id", list[_doubles.Child])

        with pytest.raises(
            InvalidType, match=r"ParentRow\.children needs children\.id to reference parents"
        ):
            compile_all(parent)

    def test_refuses_a_relation_to_an_event_without_its_own_table(self) -> None:
        with pytest.raises(
            InvalidType, match=r"Parent\.events targets ChildEvent, which has no table of its own"
        ):
            compile_all(_doubles.OtherChild, _doubles.Parent)

    @pytest.mark.parametrize(
        ("foreign_key", "children"),
        [
            pytest.param("parent_id", (_doubles.OtherChild, _doubles.Child), id="ambiguous"),
            pytest.param("missing_id", (_doubles.OtherChild, _doubles.Child), id="no-column-match"),
            pytest.param("parent_id", (_doubles.Child,), id="single-column-match"),
        ],
    )
    def test_refuses_an_unqualified_foreign_key_without_an_annotation(
        self, parent_for: _doubles.ParentFactory, foreign_key: str, children: tuple[type, ...]
    ) -> None:
        parent = parent_for(foreign_key)

        with pytest.raises(
            InvalidType, match=r"ParentRow\.children.*write table\.column or type the relation"
        ):
            compile_all(*children, parent)

    @pytest.mark.parametrize(
        ("foreign_key", "children"),
        [
            pytest.param("children.parent_id", (_doubles.OtherChild,), id="missing-table"),
            pytest.param("children.missing_id", (_doubles.Child,), id="missing-column"),
        ],
    )
    def test_refuses_a_qualified_foreign_key_without_a_matching_column(
        self, parent_for: _doubles.ParentFactory, foreign_key: str, children: tuple[type, ...]
    ) -> None:
        parent = parent_for(foreign_key)

        with pytest.raises(InvalidType, match=rf"ParentRow\.children.*'{foreign_key}'"):
            compile_all(*children, parent)

    def test_refuses_a_pending_relation_whose_target_is_absent(
        self, parent_for: _doubles.ParentFactory
    ) -> None:
        metadata = MetaData()
        compile_model(parent_for("parent_id", list[_doubles.Child]), metadata=metadata)

        with pytest.raises(
            InvalidType,
            match=r"ParentRow\.children targets Child.*not compiled in this compilation",
        ):
            compile_all(_doubles.OtherChild, metadata=metadata)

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
        self, parent_for: _doubles.ParentFactory, foreign_key: str, match: str
    ) -> None:
        parent = parent_for(foreign_key, list[_doubles.Child])

        with pytest.raises(InvalidType, match=match):
            compile_all(_doubles.OtherChild, parent, metadata=MetaData(schema="warehouse"))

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
            pytest.param(
                "parent_id", None, list[_doubles.Child], "children", id="annotated-target"
            ),
        ],
    )
    def test_resolves_the_same_foreign_key_target_in_both_read_paths(
        self,
        parent_for: _doubles.ParentFactory,
        foreign_key: str,
        schema: str | None,
        annotation: Any,
        expected: str,
    ) -> None:
        metadata = MetaData(schema=schema)
        parent = parent_for(foreign_key, annotation)

        compile_all(_doubles.OtherChild, _doubles.Child, parent, metadata=metadata)

        mapper = cast(Any, get_compiled(parent, metadata=metadata)).__mapper__
        (step,) = get_compiled_core(parent, metadata=metadata)._get_plan("default").relation_steps
        assert (
            mapper.relationships["children"].mapper.local_table.fullname,
            step.target_table.fullname,
        ) == (expected, expected)

    def test_both_read_paths_select_the_declared_column_when_two_foreign_keys_exist(
        self, parent_for: _doubles.ParentFactory
    ) -> None:
        metadata = MetaData()
        parent = parent_for("parent_id", list[_doubles.RequestedChild])

        compile_all(parent, metadata=metadata)

        mapper = cast(Any, get_compiled(parent, metadata=metadata)).__mapper__
        (step,) = get_compiled_core(parent, metadata=metadata)._get_plan("default").relation_steps
        assert (
            {remote.key for _, remote in mapper.relationships["children"].local_remote_pairs},
            step.join_columns[0][1].key,
        ) == ({"parent_id"}, "parent_id")

    @pytest.mark.parametrize(
        "prior",
        [
            pytest.param((), id="one-batch"),
            pytest.param((_doubles.ExtraTargetLink,), id="two-batches"),
        ],
    )
    def test_many_to_many_counts_declared_targets_before_they_are_compiled(
        self, parent_for: _doubles.ParentFactory, prior: tuple[type, ...]
    ) -> None:
        metadata = MetaData()
        compile_all(*prior, metadata=metadata)
        parent = parent_for.many_to_many()

        with pytest.raises(
            InvalidType,
            match=_TWO_LINK_TARGETS,
        ):
            compile_all(_doubles.ExtraTargetLink, parent, metadata=metadata)

    @pytest.mark.parametrize(
        ("model", "message"),
        [
            pytest.param(
                _doubles.Receipt, r"Receipt\.customer has no column declaring", id="no-owner-column"
            ),
            pytest.param(
                _doubles.AmbiguousReceipt,
                r"AmbiguousReceipt\.customer has multiple columns declaring foreign key "
                r"'customers\.id': \['alternate_id', 'customer_id'\]\. "
                r'use foreign_key="<column>"',
                id="ambiguous-owner-column",
            ),
            pytest.param(
                _doubles.RequestWithoutApproverColumn,
                r"has no owner column 'missing_id'",
                id="missing",
            ),
            pytest.param(
                _doubles.RequestWithWrongApproverTable,
                r"owner column 'approver_id' must declare a foreign key to 'customers'",
                id="wrong-target-table",
            ),
            pytest.param(
                _doubles.RequestWithMissingApproverTargetColumn,
                r"owner column 'approver_id' must declare a foreign key to 'customers'",
                id="missing-target-column",
            ),
            pytest.param(
                _doubles.RequestWithoutApproverFK,
                r"owner column 'approver_id' must declare a foreign key "
                r"to 'customers'",
                id="no-foreign-key",
            ),
        ],
    )
    def test_many_to_one_refuses_an_invalid_owner_column(self, model: type, message: str) -> None:
        with pytest.raises(InvalidType, match=message):
            compile_all(model)

    @pytest.mark.parametrize(
        ("link", "match"),
        [
            pytest.param(_doubles.ExtraTargetLink, _TWO_LINK_TARGETS, id="two-compiled-targets"),
            pytest.param(
                _doubles.AmbiguousChildLink,
                r"ParentRow\.children has target columns \['alternate_id', 'child_id'\]",
                id="two-target-columns",
            ),
            pytest.param(
                _doubles.OwnerOnlyLink,
                r"declares no target foreign key on 'child_links'",
                id="no-target-column",
            ),
            pytest.param(
                _doubles.WrongOwnerLink,
                r"ParentRow\.children needs child_links\.owner_id to reference parents",
                id="wrong-owner",
            ),
            pytest.param(
                _doubles.MissingTargetColumnLink,
                r"ParentRow\.children target table 'children' through 'child_links' "
                r"has no column 'missing_id'",
                id="missing-target-column",
            ),
        ],
    )
    def test_refuses_an_invalid_many_to_many_link(
        self, parent_for: _doubles.ParentFactory, link: type, match: str
    ) -> None:
        with pytest.raises(InvalidType, match=match):
            compile_all(link, _doubles.OtherChild, parent_for.many_to_many())

    def test_many_to_many_names_an_uncompiled_target(
        self, parent_for: _doubles.ParentFactory
    ) -> None:
        parent = parent_for.many_to_many(annotation=list[dict[str, object]])

        with pytest.raises(
            InvalidType,
            match=r"target table 'children' through 'child_links' is not compiled; "
            r"pass the target model",
        ):
            compile_all(_doubles.ChildLink, parent)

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
        self, parent_for: _doubles.ParentFactory, foreign_key: str, match: str
    ) -> None:
        parent = parent_for.many_to_many(foreign_key=foreign_key)

        with pytest.raises(InvalidType, match=match):
            compile_all(_doubles.ChildLink, parent)

    @pytest.mark.parametrize(
        ("annotation", "match"),
        [
            pytest.param(
                list[_doubles.OtherChild],
                r"ParentRow\.children targets OtherChild, but 'child_links' links to 'children'",
                id="different-target",
            ),
            pytest.param(
                list[_doubles.ChildEvent],
                r"ParentRow\.children targets ChildEvent, which has no table of its own",
                id="tableless-target",
            ),
        ],
    )
    def test_many_to_many_refuses_an_invalid_annotated_target(
        self, parent_for: _doubles.ParentFactory, annotation: Any, match: str
    ) -> None:
        parent = parent_for.many_to_many(annotation=annotation)

        with pytest.raises(InvalidType, match=match):
            compile_all(_doubles.ChildLink, _doubles.Child, parent)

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
        self, parent_for: _doubles.ParentFactory, secondary: str | None, match: str
    ) -> None:
        with pytest.raises(InvalidType, match=match):
            compile_all(parent_for.many_to_many(secondary=secondary))

    def test_many_to_many_resolves_its_link_in_the_default_schema(
        self, parent_for: _doubles.ParentFactory
    ) -> None:
        metadata = MetaData(schema="warehouse")
        parent = parent_for.many_to_many(foreign_key="warehouse.child_links.owner_id")

        compile_all(_doubles.ChildLink, parent, metadata=metadata)

        mapper = cast(Any, get_compiled(parent, metadata=metadata)).__mapper__
        core = get_compiled_core(parent, metadata=metadata)
        (step,) = core._get_plan("default").relation_steps
        assert (
            mapper.relationships["children"].secondary.fullname,
            step.target_table.fullname,
        ) == ("warehouse.child_links", "warehouse.children")

    def test_projection_does_not_compile_the_tableless_event(self) -> None:
        compile_all(_doubles._FqRecordWithEventProjection)

        assert get_compiled(_doubles._FqNoteEvent) is None

    @pytest.mark.usefixtures("compiled_record")
    def test_sa_relationship_attached_to_mapper(self) -> None:
        assert hasattr(get_compiled(_doubles._FqRecord), "notes")

    def test_notes_core_relation_uses_the_declared_foreign_key(
        self, compiled_record: CoreModel
    ) -> None:
        plan = compiled_record._get_plan("with_details")
        notes = next(step for step in plan.relation_steps if step.attr == "notes")

        assert notes.join_columns[0][1].key == "record_id"

    @pytest.mark.parametrize(
        ("profile", "prefer_memory"),
        [("default", False), ("with_details", True)],
        ids=["sql", "memory"],
    )
    def test_has_notes_uses_the_profile_loader(
        self, compiled_record: CoreModel, profile: str, prefer_memory: bool
    ) -> None:
        plan = compiled_record._get_plan(profile).projection_plan
        step = next(s for level in plan.levels for s in level if s.name == "has_notes")
        assert step.prefer_memory is prefer_memory


class TestRelationProjections:
    _ITEM_COUNTS = [(1, 1), (29, 0)]

    @pytest.mark.usefixtures("assignment_rows")
    @pytest.mark.parametrize(
        ("profile", "field", "expected"),
        [
            pytest.param("with_items", "item_count", _ITEM_COUNTS, id="loaded-count"),
            pytest.param("projection_only", "item_count", _ITEM_COUNTS, id="sql-count"),
            pytest.param(
                "projection_only", "linked_fields", [(1, [{"id": 5}]), (29, [])], id="linked-fields"
            ),
        ],
    )
    async def test_projects_the_rows_at_the_referenced_owner_column(
        self,
        relation_session: AsyncSession,
        profile: str,
        field: str,
        expected: list[tuple[int, Any]],
    ) -> None:
        core = get_compiled_core(_doubles.Assignment)

        rows = await core.fetch_all(
            relation_session, core.select(profile).order_by(core.id), profile
        )

        assert [(row.id, getattr(row, field)) for row in rows] == expected

    @pytest.mark.usefixtures("request_rows")
    async def test_exists_follows_the_named_owner_column(
        self, relation_session: AsyncSession
    ) -> None:
        core = get_compiled_core(_doubles.Request)
        profile = "projection_only"

        row = await core.fetch_one(relation_session, core.select(profile), profile)

        assert row.has_approver is True

    async def test_exists_compares_scope_and_uses_the_named_relation(
        self, scoped_requests: None, relation_session: AsyncSession
    ) -> None:
        core = get_compiled_core(_doubles.ScopedRequest)
        mapped = cast(Any, get_compiled(_doubles.ScopedRequest))
        relation_session.add(mapped(tenant=3, requester_id=2, approver_id=5))
        await relation_session.flush()
        profile = "projection_only"

        row = await core.fetch_one(
            relation_session, core.select(profile).where(core.tenant == 3), profile
        )

        assert row.has_approver is False

    @pytest.mark.usefixtures("node_rows")
    async def test_exists_projects_over_a_self_reference(
        self, relation_session: AsyncSession
    ) -> None:
        core = get_compiled_core(_doubles.Node)
        profile = "projection_only"

        rows = await core.fetch_all(
            relation_session, core.select(profile).order_by(core.id), profile
        )

        assert [(row.id, row.has_parent) for row in rows] == [(1, True), (2, False), (3, True)]

    @pytest.mark.usefixtures("node_rows")
    async def test_projection_filters_by_the_requested_owners(
        self, relation_session: AsyncSession, relation_selects: list[Select]
    ) -> None:
        core = get_compiled_core(_doubles.Node)
        profile = "projection_only"

        await core.fetch_one(relation_session, core.select(profile).where(core.id == 1), profile)

        _, projection = relation_selects
        assert projection.compile().params == {"id_1": [1]}


class TestRelationReads:
    _DETAILS_BY_OWNER = [(1, 5), (29, None)]
    _PARENT_ID = 2

    async def test_both_readers_follow_the_referenced_unique_owner_column(
        self, assignment_rows: None, relation_session: AsyncSession
    ) -> None:
        core = get_compiled_core(_doubles.Assignment)
        assignment = cast(Any, get_compiled(_doubles.Assignment))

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

    @pytest.mark.usefixtures("scoped_receipts")
    async def test_many_to_one_keeps_equal_ids_in_their_own_tenant(
        self,
        warehouse_metadata: MetaData,
        relation_session: AsyncSession,
        relation_selects: list[Select],
    ) -> None:
        receipt = cast(Any, get_compiled(_doubles.ScopedReceipt, metadata=warehouse_metadata))
        core = get_compiled_core(_doubles.ScopedReceipt, metadata=warehouse_metadata)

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

    @pytest.mark.usefixtures("request_rows")
    async def test_many_to_one_reads_each_explicit_owner_column(
        self, relation_session: AsyncSession
    ) -> None:
        request = cast(Any, get_compiled(_doubles.Request))
        core = get_compiled_core(_doubles.Request)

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

    @pytest.mark.usefixtures("assignment_rows")
    async def test_orm_one_to_one_uses_the_referenced_unique_column(
        self, relation_session: AsyncSession
    ) -> None:
        mapped = cast(Any, get_compiled(_doubles.Assignment))

        rows = (
            await relation_session.scalars(
                select(mapped).options(selectinload(mapped.detail)).order_by(mapped.id)
            )
        ).all()

        assert [(row.id, getattr(row.detail, "id", None)) for row in rows] == self._DETAILS_BY_OWNER

    async def test_core_one_to_one_uses_the_referenced_unique_column(
        self, assignment_rows: None, relation_session: AsyncSession
    ) -> None:
        core = get_compiled_core(_doubles.Assignment)

        rows = await core.fetch_all(relation_session, core.select().order_by(core.id))

        assert [(row.id, getattr(row.detail, "id", None)) for row in rows] == self._DETAILS_BY_OWNER

    async def test_a_self_link_uses_both_directed_joins(
        self, seeded_relations: _doubles.SeededRelations, relation_session: AsyncSession
    ) -> None:
        await seeded_relations.seed(
            _doubles.Topic,
            [
                (_doubles.Topic, {"id": 1}),
                (_doubles.Topic, {"id": 2}),
                (_doubles.TopicLink, {"source_id": 1, "target_id": 2}),
            ],
            _doubles.TopicLink,
        )
        mapped = cast(Any, get_compiled(_doubles.Topic))

        row = (
            await relation_session.scalars(
                select(mapped).options(selectinload(mapped.links)).where(mapped.id == 1)
            )
        ).one()

        assert [linked.id for linked in row.links] == [2]

    async def test_core_matches_each_row_by_its_relation_key(
        self, assignment_rows: None, relation_session: AsyncSession
    ) -> None:
        core = get_compiled_core(_doubles.Assignment)
        stmt = (
            core.select().with_only_columns(literal(1).label("id"), core.code).order_by(core.code)
        )

        rows = await core.fetch_all(relation_session, stmt)

        assert [(row.code, [item.id for item in row.items]) for row in rows] == [
            (29, [5]),
            (40, []),
        ]

    async def test_orm_self_relation_reads_the_parent(
        self, node_rows: None, relation_session: AsyncSession
    ) -> None:
        mapped = cast(Any, get_compiled(_doubles.Node))

        row = (
            await relation_session.scalars(
                select(mapped).options(selectinload(mapped.parent)).where(mapped.id == 1)
            )
        ).one()

        assert row.parent.id == self._PARENT_ID

    async def test_core_self_relation_reads_the_parent(
        self, node_rows: None, relation_session: AsyncSession
    ) -> None:
        core = get_compiled_core(_doubles.Node)

        row = await core.fetch_one(relation_session, core.select().where(core.id == 1))

        assert row.parent.id == self._PARENT_ID


@pytest.mark.usefixtures("scoped_requests")
class TestScopedRelationPersistence:
    async def test_relationship_assignment_does_not_write_foreign_key_columns(
        self, relation_session: AsyncSession
    ) -> None:
        mapped = get_compiled(_doubles.ScopedRequest)
        request = await relation_session.get(mapped, 1)
        request.approver = await relation_session.get(get_compiled(_doubles.ScopedCustomer), (2, 11))

        await relation_session.flush()

        stored = (
            await relation_session.execute(
                select(mapped.tenant, mapped.requester_id, mapped.approver_id)
            )
        ).one()
        assert tuple(stored) == (1, 2, 5)

    async def test_composite_foreign_key_refuses_a_cross_tenant_column_write(
        self, relation_session: AsyncSession
    ) -> None:
        mapped = get_compiled(_doubles.ScopedRequest)
        await relation_session.commit()
        await relation_session.execute(text("PRAGMA foreign_keys = ON"))
        request = await relation_session.get(mapped, 1)
        request.approver_id = 11

        with pytest.raises(IntegrityError, match="FOREIGN KEY constraint failed"):
            await relation_session.flush()


class TestScopedRelationWrites:
    @pytest.mark.usefixtures("scoped_requests")
    @pytest.mark.parametrize("role", ["approver", "requester"], ids=["approver", "requester"])
    async def test_cross_scope_assignment_is_refused(
        self, relation_session: AsyncSession, role: str
    ) -> None:
        mapped = get_compiled(_doubles.ScopedRequest)
        customer = get_compiled(_doubles.ScopedCustomer)
        await relation_session.commit()
        request = await relation_session.get(mapped, 1)
        setattr(request, role, await relation_session.get(customer, (2, 5)))

        with pytest.raises(
            InvalidValue, match=rf"ScopedRequest\.{role}.*owner scope 1.*target scope 2"
        ):
            await relation_session.flush()

        await relation_session.rollback()
        stored = (
            await relation_session.execute(
                select(mapped.tenant, mapped.requester_id, mapped.approver_id)
            )
        ).one()
        assert tuple(stored) == (1, 2, 5)

    async def test_same_scope_assignment_only_writes_the_approver(
        self, scoped_requests: None, relation_session: AsyncSession
    ) -> None:
        mapped = get_compiled(_doubles.ScopedRequest)
        customer = get_compiled(_doubles.ScopedCustomer)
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
        self, scoped_requests: None
    ) -> None:
        mapped = cast(Any, get_compiled(_doubles.ScopedRequest))

        relationships = mapped.__mapper__.relationships

        assert {
            name: {destination.key for _, destination in relationships[name].synchronize_pairs}
            for name in ("requester", "approver")
        } == {"requester": {"requester_id"}, "approver": {"approver_id"}}

    @pytest.mark.usefixtures("scoped_requests")
    async def test_cross_scope_insert_is_refused(self, relation_session: AsyncSession) -> None:
        mapped = get_compiled(_doubles.ScopedRequest)
        approver = await relation_session.get(get_compiled(_doubles.ScopedCustomer), (2, 5))
        relation_session.add(mapped(tenant=3, requester_id=2, approver=approver))

        with pytest.raises(
            InvalidValue, match=r"ScopedRequest\.approver.*owner scope 3.*target scope 2"
        ):
            await relation_session.flush()

    @pytest.mark.usefixtures("scoped_requests")
    async def test_clearing_a_loaded_approver_writes_null(
        self, relation_session: AsyncSession
    ) -> None:
        mapped = cast(Any, get_compiled(_doubles.ScopedRequest))
        request = (
            await relation_session.scalars(select(mapped).options(selectinload(mapped.approver)))
        ).one()
        request.approver = None

        await relation_session.flush()

        assert await relation_session.scalar(select(mapped.approver_id)) is None

    @pytest.mark.usefixtures("accounts")
    @pytest.mark.parametrize(
        "construct",
        [
            lambda mapped, account: mapped(account=account, tenant=2),
            lambda mapped, account: mapped(tenant=2, account=account),
        ],
        ids=["relation-first", "scope-first"],
    )
    async def test_scope_only_constructor_refuses_mismatch_at_flush(
        self, relation_session: AsyncSession, construct: Callable[[type, Any], Any]
    ) -> None:
        account = await relation_session.get(get_compiled(_doubles.Account), 1)
        relation_session.add(construct(get_compiled(_doubles.AccountReceipt), account))

        with pytest.raises(
            InvalidValue, match=r"AccountReceipt\.account.*owner scope 2.*target scope 1"
        ):
            await relation_session.flush()

    @pytest.mark.usefixtures("accounts")
    async def test_scope_only_constructor_accepts_a_later_matching_scope(
        self, relation_session: AsyncSession
    ) -> None:
        account = await relation_session.get(get_compiled(_doubles.Account), 2)
        mapped = cast(Any, get_compiled(_doubles.AccountReceipt))
        relation_session.add(mapped(account=account, tenant=2))

        await relation_session.flush()

        assert await relation_session.scalar(select(mapped.tenant).where(mapped.tenant == 2)) == 2

    @pytest.mark.usefixtures("accounts")
    async def test_scope_only_assignment_on_a_persistent_row_is_refused(
        self, relation_session: AsyncSession
    ) -> None:
        receipt = await relation_session.get(get_compiled(_doubles.AccountReceipt), 1)
        receipt.account = await relation_session.get(get_compiled(_doubles.Account), 2)

        with pytest.raises(
            InvalidValue, match=r"AccountReceipt\.account.*owner scope 1.*target scope 2"
        ):
            await relation_session.flush()

    @pytest.mark.usefixtures("accounts")
    @pytest.mark.parametrize(
        "detach",
        [
            lambda receipt: setattr(receipt, "account", None),
            lambda receipt: delattr(receipt, "account"),
        ],
        ids=["assign-none", "delete"],
    )
    async def test_scope_only_scalar_cannot_be_detached(
        self, relation_session: AsyncSession, detach: Callable[[Any], None]
    ) -> None:
        mapped = cast(Any, get_compiled(_doubles.AccountReceipt))
        receipt = await relation_session.get(mapped, 1, options=[selectinload(mapped.account)])

        with pytest.raises(InvalidUse, match=_RECEIPT_SCOPE_ONLY):
            detach(receipt)

    @pytest.mark.usefixtures("accounts")
    @pytest.mark.parametrize(
        "edit",
        [
            lambda account, receipt: account.receipts.append(receipt),
            lambda account, receipt: account.receipts.remove(receipt),
            lambda account, receipt: setattr(account, "receipts", []),
            lambda account, receipt: type(account)(id=3, receipts=[receipt]),
        ],
        ids=["append", "remove", "replace-with-empty", "nonempty-construction"],
    )
    async def test_scope_only_collection_refuses_edits(
        self, relation_session: AsyncSession, edit: Callable[[Any, Any], object]
    ) -> None:
        mapped = cast(Any, get_compiled(_doubles.Account))
        account = await relation_session.get(mapped, 1, options=[selectinload(mapped.receipts)])
        receipt = await relation_session.get(get_compiled(_doubles.AccountReceipt), 1)

        with pytest.raises(InvalidUse, match=_ACCOUNT_SCOPE_ONLY):
            edit(account, receipt)

    @pytest.mark.usefixtures("accounts")
    async def test_scope_only_collection_accepts_empty_construction(
        self, relation_session: AsyncSession
    ) -> None:
        mapped = cast(Any, get_compiled(_doubles.Account))
        relation_session.add(mapped(id=3, receipts=[]))

        await relation_session.flush()

        assert await relation_session.scalar(select(mapped.id).where(mapped.id == 3)) == 3

    @pytest.mark.usefixtures("unscoped_group")
    async def test_scoped_link_accepts_empty_construction(
        self, relation_session: AsyncSession
    ) -> None:
        mapped = cast(Any, get_compiled(_doubles.Group))
        relation_session.add(mapped(id=30, members=[]))

        await relation_session.flush()

        assert await relation_session.scalar(select(mapped.id).where(mapped.id == 30)) == 30

    async def test_repository_accepts_explicitly_empty_collection(
        self, group_repository: SQLAlchemyRepository[_doubles.Group, int]
    ) -> None:
        row = await group_repository.create(make(_doubles.Group, id=30, members=[]))

        assert row.id == 30

    @pytest.mark.usefixtures("assignment_rows")
    @pytest.mark.parametrize(
        ("edit", "item_id", "links"),
        [
            (lambda items, item: items.append(item), 8, [(29, 5), (29, 8)]),
            (lambda items, item: items.remove(item), 5, []),
        ],
        ids=["append", "remove"],
    )
    async def test_unscoped_collection_edits_persist(
        self,
        relation_session: AsyncSession,
        edit: Callable[[Any, Any], object],
        item_id: int,
        links: list[tuple[int, int]],
    ) -> None:
        assignments = cast(Any, get_compiled(_doubles.Assignment))
        assignment = await relation_session.get(
            assignments, 1, options=[selectinload(assignments.linked_items)]
        )
        item = await relation_session.get(get_compiled(_doubles.AssignedItem), item_id)
        edit(assignment.linked_items, item)
        await relation_session.commit()

        link = cast(Any, get_compiled(_doubles.AssignmentLink))
        result = await relation_session.execute(
            select(link.owner_code, link.item_id).order_by(link.item_id)
        )
        assert result.all() == links

    @pytest.mark.parametrize(
        ("edit", "customer_key"),
        [
            (lambda group, member: group.members.append(member), (2, 5)),
            (lambda group, member: group.members.remove(member), (2, 7)),
            (lambda group, member: setattr(group, "members", [member]), (2, 7)),
            (lambda group, member: type(group)(tenant=2, code=30, members=[member]), (2, 5)),
            (lambda group, member: group.members.append(member), (1, 7)),
        ],
        ids=["append", "remove", "replacement", "constructor", "cross-scope-append"],
    )
    async def test_scoped_collection_edit_leaves_the_link_table_unchanged(
        self,
        relation_session: AsyncSession,
        scoped_group_with_members: Any,
        edit: Callable[[Any, Any], object],
        customer_key: tuple[int, int],
    ) -> None:
        member = await relation_session.get(get_compiled(_doubles.ScopedCustomer), customer_key)

        with pytest.raises(InvalidUse, match=_SCOPED_MEMBERS_READ_ONLY):
            edit(scoped_group_with_members, member)

        await relation_session.flush()
        link = cast(Any, get_compiled(_doubles.ScopedMembership))
        result = await relation_session.execute(
            select(link.tenant, link.group_code, link.customer_id)
        )
        assert result.all() == [(2, 29, 7)]

    @pytest.mark.parametrize(
        "edit",
        [
            lambda members: members.pop(),
            lambda members: imul(members, 0),
            lambda members: members.sort(),
            lambda members: members.reverse(),
        ],
        ids=["pop", "multiply-alias", "sort", "reverse"],
    )
    def test_refused_edit_preserves_the_loaded_members(
        self, scoped_group_with_members: Any, edit: Callable[[Any], object]
    ) -> None:
        members = scoped_group_with_members.members

        with pytest.raises(InvalidUse, match=_SCOPED_MEMBERS_READ_ONLY):
            edit(members)

        assert [(member.tenant, member.id) for member in members] == [(2, 7)]

    @pytest.mark.usefixtures("memberships")
    async def test_default_loaded_clear_refuses_to_change_committed_links(
        self, relation_session: AsyncSession
    ) -> None:
        await relation_session.commit()
        group = await relation_session.get(get_compiled(_doubles.ScopedGroup), 2)

        with pytest.raises(InvalidUse, match=_SCOPED_MEMBERS_READ_ONLY):
            group.members.clear()

        await relation_session.commit()
        link = cast(Any, get_compiled(_doubles.ScopedMembership))
        result = await relation_session.execute(
            select(link.tenant, link.group_code, link.customer_id)
        )
        assert result.all() == [(2, 29, 7)]

    async def test_scope_change_with_loaded_members_is_refused_at_flush(
        self, relation_session: AsyncSession, scoped_group_with_members: Any
    ) -> None:
        scoped_group_with_members.tenant = 3

        with pytest.raises(
            InvalidValue, match=r"ScopedGroup\.members.*owner scope 3.*target scope 2"
        ):
            await relation_session.flush()

    @pytest.mark.usefixtures("unscoped_group")
    async def test_unscoped_owner_refuses_edits_to_a_scoped_link(
        self, relation_session: AsyncSession
    ) -> None:
        group = await relation_session.get(get_compiled(_doubles.Group), 29)
        member = await relation_session.get(get_compiled(_doubles.ScopedCustomer), (3, 11))

        with pytest.raises(InvalidUse, match=r"Group\.members.*write GroupMembership rows instead"):
            group.members.append(member)

        await relation_session.flush()
        link = get_compiled(_doubles.GroupMembership)
        assert (await relation_session.scalars(select(link))).all() == []

    @pytest.mark.usefixtures("memberships")
    async def test_association_model_writes_a_link_for_its_own_tenant(
        self, relation_session: AsyncSession
    ) -> None:
        link = get_compiled(_doubles.ScopedMembership)
        groups = cast(Any, get_compiled(_doubles.ScopedGroup))

        relation_session.add(link(tenant=1, group_code=29, customer_id=7))
        await relation_session.commit()

        result = await relation_session.scalars(
            select(groups).options(selectinload(groups.members)).order_by(groups.tenant)
        )
        assert [(group.tenant, [(m.tenant, m.id) for m in group.members]) for group in result] == [
            (1, [(1, 7)]),
            (2, [(2, 7)]),
        ]

    async def test_unrelated_mapper_flush_has_no_scope_listener(
        self, relation_session: AsyncSession
    ) -> None:
        await relation_session.run_sync(
            lambda session: _doubles.UnrelatedRow.metadata.create_all(session.connection())
        )
        relation_session.add(_doubles.UnrelatedRow(id=1))

        await relation_session.flush()

        assert not relation_session.sync_session.dispatch.before_flush
