"""Tests for the unified FromMongo builder and MongoSourceSpec."""

from __future__ import annotations

import warnings

import pytest

from loom.core.errors import InvalidValue
from loom.core.expr.nodes import AndExpr, EqExpr
from loom.etl.declarative.expr import col
from loom.etl.declarative.source import ExtraFieldsMode, FromMongo, FromTable
from loom.etl.declarative.source._specs import DynamoDBSourceSpec, MongoSourceSpec, SourceKind
from loom.etl.schema._schema import ColumnSchema, LoomDtype
from loom.testing import make
from tests.unit.etl.declarative.doubles import OptionalStatusOrderDoc


class TestConstruction:
    def test_basic_spec(self) -> None:
        spec = FromMongo("orders")._to_spec("orders")
        assert isinstance(spec, MongoSourceSpec)
        assert spec.alias == "orders"
        assert spec.collection == "orders"
        assert spec.filter is None
        assert spec.columns == ()
        assert spec.schema == ()
        assert spec.extra_fields_mode == "ignore"
        assert spec.batch_size == 2_000
        assert spec.limit is None

    def test_kind_is_mongo(self) -> None:
        spec = FromMongo("events")._to_spec("events")
        assert spec.kind == SourceKind.MONGO

    def test_invalid_collection_name_raises(self) -> None:
        with pytest.raises(ValueError, match="Invalid MongoDB collection"):
            FromMongo("bad name!")

    def test_collection_with_hyphen_and_underscore_is_valid(self) -> None:
        spec = FromMongo("order-items_v2")._to_spec("src")
        assert spec.collection == "order-items_v2"


class TestWhere:
    def test_where_sets_filter(self) -> None:
        spec = FromMongo("orders").where(col("status") == "active")._to_spec("orders")
        assert isinstance(spec.filter, EqExpr)

    def test_multiple_where_calls_and_predicates(self) -> None:
        spec = (
            FromMongo("orders")
            .where(col("status") == "active")
            .where(col("year") == 2024)
            ._to_spec("orders")
        )
        assert isinstance(spec.filter, AndExpr)

    def test_where_is_immutable(self) -> None:
        base = FromMongo("orders")
        filtered = base.where(col("status") == "active")
        assert base._filter is None
        assert filtered._filter is not None


class TestColumns:
    def test_columns_sets_selection(self) -> None:
        spec = FromMongo("orders").columns("_id", "status", "total")._to_spec("orders")
        assert spec.columns == ("_id", "status", "total")

    @pytest.mark.parametrize(
        "name", ["address.city", "$elemMatch", "price$usd"], ids=["dot", "dollar", "inner-dollar"]
    )
    def test_columns_rejects_paths_and_operators(self, name: str) -> None:
        source = FromMongo("orders")

        with pytest.raises(InvalidValue, match=r"\$.*top-level field.*sub-fields in the step"):
            source.columns(name)

    def test_columns_requires_at_least_one_name(self) -> None:
        source = FromMongo("orders")

        with pytest.raises(InvalidValue, match="requires at least one column name"):
            source.columns()

    def test_columns_is_immutable(self) -> None:
        base = FromMongo("orders")
        selected = base.columns("_id")
        assert base._columns == ()
        assert selected._columns == ("_id",)


class TestWithSchema:
    def test_schema_stored_in_spec(self) -> None:
        spec = FromMongo("orders").with_schema(OptionalStatusOrderDoc)._to_spec("orders")
        assert spec.schema == (
            make(ColumnSchema, name="id", dtype=LoomDtype.UTF8, nullable=True),
            make(ColumnSchema, name="status", dtype=LoomDtype.UTF8, nullable=True),
        )


class TestOnExtraFields:
    @pytest.mark.parametrize(
        "mode",
        [*ExtraFieldsMode, "ignore", "warn", "capture", "error"],
        ids=[
            "ignore-enum",
            "warn-enum",
            "capture-enum",
            "error-enum",
            "ignore-text",
            "warn-text",
            "capture-text",
            "error-text",
        ],
    )
    def test_a_mode_is_carried_as_its_member(self, mode: str) -> None:
        spec = FromMongo("orders").on_extra_fields(mode)._to_spec("orders")
        assert spec.extra_fields_mode is ExtraFieldsMode(mode)

    def test_the_default_mode_is_ignore(self) -> None:
        assert FromMongo("orders")._to_spec("orders").extra_fields_mode is ExtraFieldsMode.IGNORE

    def test_invalid_mode_raises(self) -> None:
        source = FromMongo("orders")
        with pytest.raises(ValueError, match=r"not valid\. Choose one of: \['capture', 'error'"):
            source.on_extra_fields("bad")


class TestBatchSize:
    def test_default_batch_size(self) -> None:
        spec = FromMongo("orders")._to_spec("orders")
        assert spec.batch_size == 2_000

    def test_custom_batch_size(self) -> None:
        spec = FromMongo("orders").batch_size(500)._to_spec("orders")
        assert spec.batch_size == 500

    @pytest.mark.parametrize(
        "batch_size",
        [
            pytest.param(0, id="batch_size_zero_raises"),
            pytest.param(50001, id="batch_size_too_high_raises"),
            pytest.param(2.5, id="batch_size_not_integer_raises"),
            pytest.param(True, id="batch_size_bool_raises"),
        ],
    )
    def test_batch_size_out_of_range_raises(self, batch_size: int) -> None:
        source = FromMongo("orders")
        with pytest.raises(ValueError, match="between 1 and 50000"):
            source.batch_size(batch_size)

    def test_batch_size_boundary_values(self) -> None:
        assert FromMongo("orders").batch_size(1)._batch_size == 1
        assert FromMongo("orders").batch_size(50_000)._batch_size == 50_000


class TestLimit:
    def test_limit_stored_in_spec(self) -> None:
        spec = FromMongo("orders").limit(100)._to_spec("orders")
        assert spec.limit == 100

    def test_limit_zero_raises(self) -> None:
        source = FromMongo("orders")
        with pytest.raises(ValueError, match=">= 1"):
            source.limit(0)


class TestRepr:
    def test_repr_includes_collection(self) -> None:
        assert "orders" in repr(FromMongo("orders"))


class TestMongoSourceSpecValidation:
    @pytest.mark.parametrize("batch_size", [0, 2.5, True], ids=["zero", "not_integer", "bool"])
    def test_batch_size_out_of_range_raises(self, batch_size: float) -> None:
        with pytest.raises(InvalidValue, match="batch_size"):
            make(MongoSourceSpec, alias="orders", collection="orders", batch_size=batch_size)

    @pytest.mark.parametrize("limit", [0, -1], ids=["zero", "negative"])
    def test_limit_below_one_raises(self, limit: int) -> None:
        with pytest.raises(InvalidValue, match=r"^limit must be >= 1$"):
            make(MongoSourceSpec, alias="orders", collection="orders", limit=limit)


@pytest.mark.parametrize(
    ("spec_type", "location"),
    [
        pytest.param(MongoSourceSpec, {"collection": "orders"}, id="mongo"),
        pytest.param(DynamoDBSourceSpec, {"table": "orders"}, id="dynamodb"),
    ],
)
class TestDocumentSpecColumns:
    def test_document_specs_refuse_undeclared_columns(
        self, spec_type: type[MongoSourceSpec | DynamoDBSourceSpec], location: dict[str, str]
    ) -> None:
        schema = (make(ColumnSchema, name="id", dtype=LoomDtype.UTF8),)
        with pytest.raises(InvalidValue, match=r"status.*declared schema"):
            make(spec_type, alias="orders", columns=("id", "status"), schema=schema, **location)

    def test_spec_requires_keyword_arguments(
        self, spec_type: type[MongoSourceSpec | DynamoDBSourceSpec], location: dict[str, str]
    ) -> None:
        with pytest.raises(TypeError, match="positional"):
            spec_type("orders", **location)


class TestTableSpecColumns:
    def test_table_allows_undeclared_columns(self) -> None:
        spec = (
            FromTable("raw.orders")
            .with_schema(OptionalStatusOrderDoc)
            .columns("id", "total")
            ._to_spec("orders")
        )
        assert spec.undeclared_columns == ("total",)


class TestETLStepIntegration:
    def test_from_mongo_recognised_as_inline_source(self) -> None:
        from loom.etl.declarative.target import IntoTemp
        from loom.etl.pipeline._step import ETLStep, _SourceForm

        class BuildOrdersStep(ETLStep):
            orders = FromMongo("orders")
            target = IntoTemp("raw_orders")

            def execute(self, params, *, orders): ...

        assert BuildOrdersStep._source_form == _SourceForm.INLINE
        assert "orders" in BuildOrdersStep._inline_sources

    def test_source_set_with_from_mongo(self) -> None:
        from loom.etl.declarative.source._from import SourceSet

        class OrderSources(SourceSet):
            orders = FromMongo("orders")

        assert "orders" in OrderSources._sources


class TestFromMongoDeprecation:
    def test_one_declaration_warns_once_at_the_caller(self) -> None:
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always", DeprecationWarning)
            FromMongo("orders").columns("id").batch_size(10)

        (warning,) = caught
        assert warning.filename == __file__

    def test_the_warning_names_the_replacement_and_the_removal(self) -> None:
        with pytest.warns(DeprecationWarning, match="removed in 13.0.0: .* 'store:' .* FromTable"):
            FromMongo("orders")
