"""Tests for IntoTable and IntoFile target declarations."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import pytest

from loom.core.errors import InvalidType
from loom.core.routing import LogicalRef
from loom.core.schema import SchemaMode
from loom.etl.declarative._format import Format
from loom.etl.declarative.expr import col
from loom.etl.declarative.expr._params import params
from loom.etl.declarative.expr._refs import TableRef
from loom.etl.declarative.target import (
    IntoFile,
    IntoTable,
    IntoTemp,
    UpsertDeleteFlagError,
)
from loom.etl.declarative.target._file import FileSpec
from loom.etl.declarative.target._table import (
    AppendSpec,
    ReplaceBySpec,
    ReplacePartitionValuesSpec,
    ReplaceSpec,
    ReplaceWhereSpec,
    UpdateSpec,
    UpsertSpec,
)
from loom.etl.declarative.target._temp import TempFanInSpec, TempSpec
from loom.etl.temp import TempScope
from tests.unit.etl.models import Order, Visit

_ORDERS = TableRef("staging.orders")


_MERGE_COLUMNS: dict[str, Any] = {
    "partitions": ("year", "month"),
    "never_update": ("created_at",),
    "update_only": ("status",),
}


class TestIntoTableModes:
    @staticmethod
    def _same_spec(spec: object, expected: object) -> bool:
        """Whether *spec* holds the same fields as *expected*, compared by ``repr``.

        ``==`` cannot tell: it compares a ``ParamExpr`` field with ``ParamExpr.__eq__``,
        which builds a predicate expression that is always truthy.
        """
        return repr(spec) == repr(expected)

    @pytest.mark.parametrize(
        ("build", "expected"),
        [
            pytest.param(lambda t: t, ReplaceSpec(table_ref=_ORDERS), id="default"),
            pytest.param(
                lambda t: t.append(streaming=True),
                AppendSpec(table_ref=_ORDERS, streaming=True),
                id="append",
            ),
            pytest.param(lambda t: t.replace(), ReplaceSpec(table_ref=_ORDERS), id="replace"),
            pytest.param(
                lambda t: t.replace(
                    schema_mode=SchemaMode.EVOLVE, allow_empty=False, streaming=True
                ),
                ReplaceSpec(
                    table_ref=_ORDERS,
                    schema_mode=SchemaMode.EVOLVE,
                    allow_empty=False,
                    streaming=True,
                ),
                id="replace-with-options",
            ),
            pytest.param(
                lambda t: t.replace_partitions("year", "month", streaming=True),
                ReplaceBySpec(
                    table_ref=_ORDERS, columns=("year", "month"), partitioned=True, streaming=True
                ),
                id="replace-partitions",
            ),
            pytest.param(
                lambda t: t.replace_by("day"),
                ReplaceBySpec(table_ref=_ORDERS, columns=("day",)),
                id="replace-by",
            ),
            pytest.param(
                lambda t: t.replace_by("streaming", streaming=True),
                ReplaceBySpec(table_ref=_ORDERS, columns=("streaming",), streaming=True),
                id="replace-by-a-column-named-streaming",
            ),
            pytest.param(
                lambda t: t.replace_partitions(
                    values={"year": params.run_date.year, "month": params.run_date.month},
                    schema_mode=SchemaMode.EVOLVE,
                ),
                ReplacePartitionValuesSpec(
                    table_ref=_ORDERS,
                    values=(("year", params.run_date.year), ("month", params.run_date.month)),
                    schema_mode=SchemaMode.EVOLVE,
                ),
                id="replace-partitions-values",
            ),
            pytest.param(
                lambda t: t.replace_partitions(values={"streaming": params.run_date.year}),
                ReplacePartitionValuesSpec(
                    table_ref=_ORDERS, values=(("streaming", params.run_date.year),)
                ),
                id="replace-partitions-values-a-column-named-streaming",
            ),
            pytest.param(
                lambda t: t.replace_where(
                    col("date") >= params.run_date, schema_mode=SchemaMode.EVOLVE, streaming=True
                ),
                ReplaceWhereSpec(
                    table_ref=_ORDERS,
                    replace_predicate=col("date") >= params.run_date,
                    schema_mode=SchemaMode.EVOLVE,
                    streaming=True,
                ),
                id="replace-where",
            ),
            pytest.param(
                lambda t: t.upsert(keys=("order_id",)),
                UpsertSpec(table_ref=_ORDERS, declared_keys=("order_id",)),
                id="upsert",
            ),
            pytest.param(
                lambda t: t.upsert(keys=("order_id",), **_MERGE_COLUMNS),
                UpsertSpec(table_ref=_ORDERS, declared_keys=("order_id",), **_MERGE_COLUMNS),
                id="upsert-with-columns",
            ),
            pytest.param(
                lambda t: t.upsert(keys=("id",), delete_flag="_deleted"),
                UpsertSpec(table_ref=_ORDERS, declared_keys=("id",), delete_flag="_deleted"),
                id="upsert-with-delete-flag",
            ),
            pytest.param(
                lambda t: t.update(keys=("order_id",)),
                UpdateSpec(table_ref=_ORDERS, declared_keys=("order_id",)),
                id="update",
            ),
            pytest.param(
                lambda t: t.update(keys=("order_id",), **_MERGE_COLUMNS),
                UpdateSpec(table_ref=_ORDERS, declared_keys=("order_id",), **_MERGE_COLUMNS),
                id="update-with-columns",
            ),
        ],
    )
    def test_each_mode_declares_its_spec(
        self, build: Callable[[IntoTable], IntoTable], expected: object
    ) -> None:
        assert self._same_spec(build(IntoTable("staging.orders"))._to_spec(), expected)

    @pytest.mark.parametrize(
        ("declare", "message"),
        [
            pytest.param(
                lambda t: t.replace_partitions(),
                "Name them.*declare __partition_by__",
                id="partitions-neither",
            ),
            pytest.param(
                lambda _: IntoTable(Order).replace_partitions(),
                "declare __partition_by__",
                id="partitions-of-a-model-declaring-none",
            ),
            pytest.param(
                lambda t: t.replace_partitions("year", values={"month": params.run_date.month}),
                "exactly one",
                id="partitions-both",
            ),
            pytest.param(
                lambda t: t.replace_partitions(values={}), "exactly one", id="partitions-no-value"
            ),
            pytest.param(
                lambda t: t.replace_partitions("year", values={}),
                "exactly one",
                id="partitions-columns-and-no-value",
            ),
            pytest.param(lambda t: t.replace_by(), "at least one column", id="by-no-column"),
        ],
    )
    def test_a_partial_replace_refuses_a_declaration_naming_no_rows(
        self, declare: Callable[[IntoTable], IntoTable], message: str
    ) -> None:
        with pytest.raises(ValueError, match=message):
            declare(IntoTable("staging.orders"))

    @pytest.mark.parametrize(
        ("columns", "expected"),
        [
            pytest.param((), ("year", "region"), id="from-the-model"),
            pytest.param(("year",), ("year",), id="some-of-them"),
        ],
    )
    def test_a_model_target_replaces_partitions_by_its_declared_columns(
        self, columns: tuple[str, ...], expected: tuple[str, ...]
    ) -> None:
        spec = IntoTable(Visit).replace_partitions(*columns)._to_spec()

        assert self._same_spec(
            spec,
            ReplaceBySpec(
                table_ref=TableRef("sales.visit"), model=Visit, columns=expected, partitioned=True
            ),
        )

    def test_partition_values_refuse_a_literal_value(self) -> None:
        values: dict[str, Any] = {"year": params.run_date.year, "month": 1}
        orders = IntoTable("staging.orders")

        with pytest.raises(InvalidType, match=r"\['month'\] are not"):
            orders.replace_partitions(values=values)

    def test_write_methods_return_new_instance(self) -> None:
        base = IntoTable("staging.orders")
        appended = base.append()
        assert appended is not base
        assert isinstance(base._to_spec(), ReplaceSpec)

    @pytest.mark.parametrize(
        "table_ref,expected",
        [
            ("staging.orders", TableRef("staging.orders")),
            (LogicalRef("staging.orders"), TableRef("staging.orders")),
            (TableRef("staging.orders"), TableRef("staging.orders")),
        ],
    )
    def test_table_ref_normalization(
        self,
        table_ref: str | LogicalRef | TableRef,
        expected: TableRef,
    ) -> None:
        spec = IntoTable(table_ref)._to_spec()
        assert spec.table_ref == expected

    @pytest.mark.parametrize(
        "declare",
        [
            lambda: IntoTable("staging.orders").append(allow_empty=False),  # type: ignore[call-arg]
            lambda: IntoTable("staging.orders").upsert(keys=("id",), allow_empty=False),  # type: ignore[call-arg]
        ],
    )
    def test_allow_empty_is_only_a_replace_option(self, declare: Callable[[], Any]) -> None:
        with pytest.raises(TypeError, match="allow_empty"):
            declare()

    @pytest.mark.parametrize("flag", ["", "   "])
    def test_upsert_rejects_a_blank_delete_flag(self, flag: str) -> None:
        with pytest.raises(UpsertDeleteFlagError, match="must name a source column") as info:
            IntoTable("staging.orders").upsert(keys=("id",), delete_flag=flag)
        assert info.value.column == flag

    @pytest.mark.parametrize(
        ("build", "method"),
        [
            pytest.param(lambda t: t.append(), "append", id="append"),
            pytest.param(lambda t: t.replace_by("day"), "replace_by", id="replace-by"),
            pytest.param(
                lambda t: t.replace_partitions("year"), "replace_partitions", id="partitions"
            ),
            pytest.param(
                lambda t: t.replace_partitions(values={"year": params.run_date.year}),
                "replace_partitions",
                id="partitions-values",
            ),
            pytest.param(
                lambda t: t.replace_where(col("year") == params.run_date.year),
                "replace_where",
                id="where",
            ),
        ],
    )
    def test_repr_names_the_declaring_method(
        self, build: Callable[[IntoTable], IntoTable], method: str
    ) -> None:
        assert repr(build(IntoTable("staging.orders"))) == (
            f"IntoTable('staging.orders', mode={method!r})"
        )


class TestIntoFile:
    @pytest.mark.parametrize(
        ("target", "expected"),
        [
            pytest.param(
                IntoFile("s3://exports/report_{run_date}.csv", format=Format.CSV),
                FileSpec(path="s3://exports/report_{run_date}.csv", format=Format.CSV),
                id="path",
            ),
            pytest.param(
                IntoFile("s3://out/report.xlsx", format=Format.XLSX),
                FileSpec(path="s3://out/report.xlsx", format=Format.XLSX),
                id="xlsx-path",
            ),
            pytest.param(
                IntoFile.from_alias("exports_daily", format=Format.PARQUET),
                FileSpec(path="exports_daily", format=Format.PARQUET, is_alias=True),
                id="alias",
            ),
        ],
    )
    def test_a_declaration_names_its_file(self, target: IntoFile, expected: FileSpec) -> None:
        assert target._to_spec() == expected

    def test_repr_includes_path_and_format(self) -> None:
        repr_value = repr(IntoFile("s3://out/report.xlsx", format=Format.XLSX))
        assert "s3://out/report.xlsx" in repr_value
        assert "xlsx" in repr_value


class TestIntoTemp:
    @pytest.mark.parametrize(
        "is_fan_in,expected_type",
        [
            (False, TempSpec),
            (True, TempFanInSpec),
        ],
    )
    def test_to_spec_selects_variant(self, is_fan_in: bool, expected_type: type[Any]) -> None:
        spec = IntoTemp("normalized", scope=TempScope.RUN_KEY, is_fan_in=is_fan_in)._to_spec()
        assert isinstance(spec, expected_type)
        assert spec.temp_name == "normalized"
        assert spec.temp_scope is TempScope.RUN_KEY

    def test_repr_includes_name_scope_and_fan_in(self) -> None:
        repr_value = repr(IntoTemp("parts", scope=TempScope.ATTEMPT, is_fan_in=True))
        assert "IntoTemp('parts'" in repr_value
        assert "is_fan_in=True" in repr_value
