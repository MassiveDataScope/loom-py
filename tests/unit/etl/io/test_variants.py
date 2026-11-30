"""Tests for TargetSpec variant structs — frozen dataclasses, field contracts."""

from __future__ import annotations

from dataclasses import replace

import pytest

from loom.etl import col
from loom.etl.checkpoint import CheckpointScope
from loom.etl.declarative._format import Format
from loom.etl.declarative.expr._params import params
from loom.etl.declarative.expr._refs import TableRef
from loom.etl.declarative.target import SchemaMode, TargetSpec
from loom.etl.declarative.target._file import FileSpec
from loom.etl.declarative.target._table import (
    AppendSpec,
    MergeSpec,
    ReplaceBySpec,
    ReplacePartitionsSpec,
    ReplaceSpec,
    ReplaceWhereSpec,
)
from loom.etl.declarative.target._temp import TempFanInSpec, TempSpec
from tests.unit.etl.doubles import UPDATE, UPSERT

_REF = TableRef("staging.out")
_PRED = col("year") == params.run_date.year


class TestTableVariants:
    def test_append_defaults(self) -> None:
        spec = AppendSpec(table_ref=_REF)
        assert spec.table_ref is _REF
        assert spec.schema_mode is SchemaMode.STRICT

    def test_replace_defaults(self) -> None:
        spec = ReplaceSpec(table_ref=_REF)
        assert spec.table_ref is _REF
        assert spec.schema_mode is SchemaMode.STRICT

    @pytest.mark.parametrize(
        ("spec", "physical"),
        [
            pytest.param(ReplaceBySpec(table_ref=_REF, columns=("day",)), (), id="by"),
            pytest.param(
                ReplacePartitionsSpec(table_ref=_REF, columns=("year", "month")),
                ("year", "month"),
                id="partitions",
            ),
        ],
    )
    def test_only_a_partition_replace_requires_physical_partitions(
        self, spec: ReplaceBySpec, physical: tuple[str, ...]
    ) -> None:
        assert spec.physical_partitions == physical

    def test_replace_where_stores_predicate(self) -> None:
        spec = ReplaceWhereSpec(table_ref=_REF, replace_predicate=_PRED)
        assert spec.replace_predicate is _PRED

    def test_declared_keys_are_the_merge_keys(self) -> None:
        assert UPSERT.keys == ("id",)

    @pytest.mark.parametrize(
        "spec",
        [
            AppendSpec(table_ref=_REF),
            ReplaceSpec(table_ref=_REF),
            ReplacePartitionsSpec(table_ref=_REF, columns=("year",)),
            ReplaceBySpec(table_ref=_REF, columns=("day",)),
            ReplaceWhereSpec(table_ref=_REF, replace_predicate=_PRED),
            UPSERT,
            UPDATE,
        ],
    )
    def test_table_variants_are_frozen(self, spec: object) -> None:
        with pytest.raises((AttributeError, TypeError)):
            spec.table_ref = TableRef("other.table")  # type: ignore[union-attr]

    @pytest.mark.parametrize(
        "spec",
        [
            AppendSpec(table_ref=_REF),
            ReplaceSpec(table_ref=_REF),
            ReplacePartitionsSpec(table_ref=_REF, columns=("year",)),
            ReplaceBySpec(table_ref=_REF, columns=("day",)),
            ReplaceWhereSpec(table_ref=_REF, replace_predicate=_PRED),
            UPSERT,
            UPDATE,
            FileSpec(path="s3://bucket/out.csv", format=Format.CSV),
            TempSpec(temp_name="normalized", temp_scope=CheckpointScope.RUN),
            TempFanInSpec(temp_name="parts", temp_scope=CheckpointScope.RUN),
        ],
    )
    def test_all_variants_are_target_spec(self, spec: object) -> None:
        assert isinstance(spec, TargetSpec)  # type: ignore[arg-type]


class TestMergeSpec:
    @pytest.mark.parametrize(
        ("spec", "columns", "expected"),
        [
            pytest.param(UPSERT, ("id", "name", "value"), ("name", "value"), id="all-but-keys"),
            pytest.param(
                replace(UPSERT, partitions=("year",)),
                ("id", "year", "name"),
                ("name",),
                id="all-but-partitions",
            ),
            pytest.param(
                replace(UPSERT, update_only=("id", "name")),
                ("id", "name", "value"),
                ("name",),
                id="update-only-drops-keys",
            ),
            pytest.param(
                replace(UPSERT, never_update=("created_at",)),
                ("id", "name", "created_at"),
                ("name",),
                id="all-but-never-updated",
            ),
            pytest.param(
                replace(UPSERT, update_only=("value", "name")),
                ("id", "name", "value", "created_at"),
                ("value", "name"),
                id="update-only-in-its-order",
            ),
            pytest.param(
                replace(UPSERT, delete_flag="_deleted"),
                ("id", "name", "_deleted"),
                ("name",),
                id="all-but-the-delete-flag",
            ),
        ],
    )
    def test_update_columns_are_what_update_set_writes(
        self, spec: MergeSpec, columns: tuple[str, ...], expected: tuple[str, ...]
    ) -> None:
        assert spec.update_columns(columns) == expected

    def test_never_updated_keys_are_the_keys_never_update_names(self) -> None:
        spec = replace(UPSERT, never_update=("id", "created_at"))

        assert spec.never_updated_keys == {"id"}

    def test_match_columns_are_the_keys_and_the_partitions(self) -> None:
        spec = replace(UPDATE, partitions=("year",))

        assert spec.match_columns == {"id", "year"}

    @pytest.mark.parametrize(
        ("spec", "expected"),
        [
            pytest.param(replace(UPDATE, update_only=("id",)), True, id="update-only-absorbed"),
            pytest.param(
                replace(UPDATE, update_only=("id", "status")),
                False,
                id="update-only-with-a-written-column",
            ),
            pytest.param(
                replace(UPSERT, update_only=("id",)),
                False,
                id="upsert-update-only-absorbed-still-inserts",
            ),
            pytest.param(UPDATE, False, id="update-without-update-only"),
        ],
    )
    def test_is_no_op_only_when_an_update_can_write_nothing(
        self, spec: MergeSpec, expected: bool
    ) -> None:
        assert spec.is_no_op is expected

    @pytest.mark.parametrize(
        ("spec", "expected"),
        [
            pytest.param(UPDATE, None, id="update"),
            pytest.param(replace(UPSERT, delete_flag="_deleted"), None, id="upsert-free-flag"),
            pytest.param(replace(UPSERT, delete_flag="id"), "keys", id="upsert-flag-is-a-key"),
            pytest.param(
                replace(UPSERT, delete_flag="_deleted", partitions=("_deleted",)),
                "partitions",
                id="upsert-flag-is-a-partition",
            ),
            pytest.param(
                replace(UPSERT, delete_flag="_deleted", never_update=("_deleted",)),
                "never_update",
                id="upsert-flag-is-never-updated",
            ),
            pytest.param(
                replace(UPSERT, delete_flag="_deleted", update_only=("_deleted",)),
                "update_only",
                id="upsert-flag-is-update-only",
            ),
        ],
    )
    def test_delete_flag_conflict_names_the_option_sharing_the_flag(
        self, spec: MergeSpec, expected: str | None
    ) -> None:
        assert spec.delete_flag_conflict == expected


class TestFileSpec:
    def test_stores_path_and_format(self) -> None:
        spec = FileSpec(path="s3://bucket/out.csv", format=Format.CSV)
        assert spec.path == "s3://bucket/out.csv"
        assert spec.format is Format.CSV
        assert spec.write_options is None

    def test_is_alias_defaults_false(self) -> None:
        spec = FileSpec(path="s3://bucket/out.csv", format=Format.CSV)
        assert spec.is_alias is False

    def test_is_alias_true_when_set(self) -> None:
        spec = FileSpec(path="exports_daily", format=Format.PARQUET, is_alias=True)
        assert spec.is_alias is True

    def test_frozen(self) -> None:
        spec = FileSpec(path="out.csv", format=Format.CSV)
        with pytest.raises((AttributeError, TypeError)):
            spec.path = "other.csv"  # type: ignore[misc]


class TestTempVariants:
    def test_temp_spec(self) -> None:
        spec = TempSpec(temp_name="norm", temp_scope=CheckpointScope.RUN)
        assert spec.temp_name == "norm"
        assert spec.temp_scope is CheckpointScope.RUN

    def test_temp_fan_in_spec(self) -> None:
        spec = TempFanInSpec(temp_name="parts", temp_scope=CheckpointScope.RUN)
        assert spec.temp_name == "parts"

    def test_temp_and_fan_in_are_distinct_types(self) -> None:
        assert type(TempSpec(temp_name="x", temp_scope=CheckpointScope.RUN)) is not type(
            TempFanInSpec(temp_name="x", temp_scope=CheckpointScope.RUN)
        )
