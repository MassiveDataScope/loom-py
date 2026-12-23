"""Tests for the FromDynamoDB builder and DynamoDBSourceSpec."""

from __future__ import annotations

import pytest

from loom.core.errors import InvalidValue
from loom.core.expr.nodes import AndExpr, EqExpr
from loom.etl.declarative.expr import col
from loom.etl.declarative.source import ExtraFieldsMode, FromDynamoDB
from loom.etl.declarative.source._specs import DynamoDBSourceSpec, SourceKind
from loom.etl.schema._schema import ColumnSchema, LoomDtype
from loom.testing import make
from tests.unit.etl.declarative.doubles import OptionalStatusOrderDoc


class TestConstruction:
    def test_basic_spec(self) -> None:
        spec = FromDynamoDB("orders")._to_spec("orders")
        assert isinstance(spec, DynamoDBSourceSpec)
        assert spec.alias == "orders"
        assert spec.table == "orders"
        assert spec.filter is None
        assert spec.columns == ()
        assert spec.schema == ()
        assert spec.extra_fields_mode == "ignore"
        assert spec.batch_size == 1_000
        assert spec.limit is None
        assert spec.consistent_read is False
        assert spec.total_segments is None

    def test_kind_is_dynamodb(self) -> None:
        spec = FromDynamoDB("events")._to_spec("events")
        assert spec.kind == SourceKind.DYNAMODB

    @pytest.mark.parametrize(
        "table",
        [
            pytest.param("bad name!", id="invalid_table_name_raises"),
            pytest.param("ab", id="too_short_table_name_raises"),
        ],
    )
    def test_invalid_table_name_raises(self, table: str) -> None:
        with pytest.raises(ValueError, match="Invalid DynamoDB table"):
            FromDynamoDB(table)

    def test_too_long_table_name_raises(self) -> None:
        with pytest.raises(ValueError, match="Invalid DynamoDB table"):
            FromDynamoDB("t" * 256)

    def test_table_with_dot_hyphen_underscore_is_valid(self) -> None:
        spec = FromDynamoDB("prod.order-items_v2")._to_spec("src")
        assert spec.table == "prod.order-items_v2"


class TestWhere:
    def test_where_sets_filter(self) -> None:
        spec = FromDynamoDB("orders").where(col("status") == "active")._to_spec("orders")
        assert isinstance(spec.filter, EqExpr)

    def test_multiple_where_calls_and_predicates(self) -> None:
        spec = (
            FromDynamoDB("orders")
            .where(col("status") == "active")
            .where(col("year") == 2024)
            ._to_spec("orders")
        )
        assert isinstance(spec.filter, AndExpr)

    def test_where_is_immutable(self) -> None:
        base = FromDynamoDB("orders")
        filtered = base.where(col("status") == "active")
        assert base._filter is None
        assert filtered._filter is not None


class TestColumns:
    def test_columns_sets_selection(self) -> None:
        spec = FromDynamoDB("orders").columns("pk", "status", "total")._to_spec("orders")
        assert spec.columns == ("pk", "status", "total")

    @pytest.mark.parametrize("names", [("pk", ""), ("   ",)], ids=["empty", "blank"])
    def test_columns_rejects_blank_names(self, names: tuple[str, ...]) -> None:
        source = FromDynamoDB("orders")

        with pytest.raises(
            InvalidValue, match=r"FromDynamoDB\.columns\(\) names must be non-empty"
        ):
            source.columns(*names)

    def test_columns_requires_at_least_one_name(self) -> None:
        source = FromDynamoDB("orders")

        with pytest.raises(InvalidValue, match="requires at least one column name"):
            source.columns()

    def test_columns_is_immutable(self) -> None:
        base = FromDynamoDB("orders")
        selected = base.columns("pk")
        assert base._columns == ()
        assert selected._columns == ("pk",)


class TestWithSchema:
    def test_schema_stored_in_spec(self) -> None:
        spec = FromDynamoDB("orders").with_schema(OptionalStatusOrderDoc)._to_spec("orders")
        assert spec.schema == (
            make(ColumnSchema, name="id", dtype=LoomDtype.UTF8, nullable=True),
            make(ColumnSchema, name="status", dtype=LoomDtype.UTF8, nullable=True),
        )

    def test_with_schema_is_immutable(self) -> None:
        base = FromDynamoDB("orders")
        with_schema = base.with_schema(OptionalStatusOrderDoc)
        assert base._schema == ()
        assert with_schema._schema != ()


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
        spec = FromDynamoDB("orders").on_extra_fields(mode)._to_spec("orders")
        assert spec.extra_fields_mode is ExtraFieldsMode(mode)

    def test_the_default_mode_is_ignore(self) -> None:
        assert FromDynamoDB("orders")._to_spec("orders").extra_fields_mode is ExtraFieldsMode.IGNORE

    def test_invalid_mode_raises(self) -> None:
        source = FromDynamoDB("orders")
        with pytest.raises(ValueError, match=r"not valid\. Choose one of: \['capture', 'error'"):
            source.on_extra_fields("bad")


class TestBatchSize:
    def test_default_batch_size(self) -> None:
        spec = FromDynamoDB("orders")._to_spec("orders")
        assert spec.batch_size == 1_000

    def test_custom_batch_size(self) -> None:
        spec = FromDynamoDB("orders").batch_size(500)._to_spec("orders")
        assert spec.batch_size == 500

    @pytest.mark.parametrize(
        "batch_size",
        [
            pytest.param(0, id="batch_size_zero_raises"),
            pytest.param(10001, id="batch_size_too_high_raises"),
            pytest.param(2.5, id="batch_size_not_integer_raises"),
            pytest.param(True, id="batch_size_bool_raises"),
        ],
    )
    def test_batch_size_out_of_range_raises(self, batch_size: int) -> None:
        source = FromDynamoDB("orders")
        with pytest.raises(ValueError, match="between 1 and 10000"):
            source.batch_size(batch_size)

    def test_batch_size_boundary_values(self) -> None:
        assert FromDynamoDB("orders").batch_size(1)._batch_size == 1
        assert FromDynamoDB("orders").batch_size(10_000)._batch_size == 10_000


class TestLimit:
    def test_limit_stored_in_spec(self) -> None:
        spec = FromDynamoDB("orders").limit(100)._to_spec("orders")
        assert spec.limit == 100

    def test_limit_zero_raises(self) -> None:
        source = FromDynamoDB("orders")
        with pytest.raises(ValueError, match=">= 1"):
            source.limit(0)


class TestConsistentRead:
    def test_default_is_eventually_consistent(self) -> None:
        assert FromDynamoDB("orders")._to_spec("orders").consistent_read is False

    def test_enable_consistent_read(self) -> None:
        spec = FromDynamoDB("orders").consistent_read()._to_spec("orders")
        assert spec.consistent_read is True

    def test_consistent_read_is_immutable(self) -> None:
        base = FromDynamoDB("orders")
        consistent = base.consistent_read()
        assert base._consistent_read is False
        assert consistent._consistent_read is True


class TestParallelScan:
    def test_total_segments_stored_in_spec(self) -> None:
        spec = FromDynamoDB("orders").parallel_scan(8)._to_spec("orders")
        assert spec.total_segments == 8

    @pytest.mark.parametrize(
        "segments",
        [
            pytest.param(1, id="below_minimum_raises"),
            pytest.param(65, id="above_maximum_raises"),
        ],
    )
    def test_parallel_scan_out_of_range_raises(self, segments: int) -> None:
        source = FromDynamoDB("orders")
        with pytest.raises(ValueError, match="between 2 and 64"):
            source.parallel_scan(segments)

    def test_boundary_values(self) -> None:
        assert FromDynamoDB("orders").parallel_scan(2)._total_segments == 2
        assert FromDynamoDB("orders").parallel_scan(64)._total_segments == 64


class TestRepr:
    def test_repr_includes_table(self) -> None:
        assert "orders" in repr(FromDynamoDB("orders"))


class TestDynamoDbSourceSpecValidation:
    @pytest.mark.parametrize("batch_size", [0, 2.5, True], ids=["zero", "not_integer", "bool"])
    def test_batch_size_out_of_range_raises(self, batch_size: float) -> None:
        with pytest.raises(InvalidValue, match="batch_size"):
            make(DynamoDBSourceSpec, alias="orders", table="orders", batch_size=batch_size)

    def test_total_segments_out_of_range_raises(self) -> None:
        with pytest.raises(ValueError, match="total_segments"):
            make(DynamoDBSourceSpec, alias="orders", table="orders", total_segments=1)

    @pytest.mark.parametrize("limit", [0, -1], ids=["zero", "negative"])
    def test_limit_below_one_raises(self, limit: int) -> None:
        with pytest.raises(InvalidValue, match=r"^limit must be >= 1$"):
            make(DynamoDBSourceSpec, alias="orders", table="orders", limit=limit)


class TestETLStepIntegration:
    def test_from_dynamodb_recognised_as_inline_source(self) -> None:
        from loom.etl.declarative.target import IntoTemp
        from loom.etl.pipeline._step import ETLStep, _SourceForm

        class BuildOrdersStep(ETLStep):
            orders = FromDynamoDB("orders")
            target = IntoTemp("raw_orders")

            def execute(self, params, *, orders): ...

        assert BuildOrdersStep._source_form == _SourceForm.INLINE
        assert "orders" in BuildOrdersStep._inline_sources

    def test_source_set_with_from_dynamodb(self) -> None:
        from loom.etl.declarative.source._from import SourceSet

        class OrderSources(SourceSet):
            orders = FromDynamoDB("orders")

        assert "orders" in OrderSources._sources


class TestMessagesOmitTheReceivedValue:
    def test_batch_size_error_does_not_echo_the_value(self) -> None:
        source = FromDynamoDB("orders")

        with pytest.raises(ValueError, match="between 1 and 10000") as excinfo:
            source.batch_size(54321)

        assert "54321" not in str(excinfo.value)
