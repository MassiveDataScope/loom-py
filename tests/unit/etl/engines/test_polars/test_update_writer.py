"""Integration tests for PolarsTargetWriter matched-only UPDATE/MERGE.

Requires polars and deltalake.  The module is skipped automatically when
either is absent (see conftest.py).
"""

from __future__ import annotations

from dataclasses import replace

import polars as pl
import pytest

from loom.etl.declarative.expr._refs import TableRef
from loom.etl.schema._schema import SchemaNotFoundError
from loom.etl.storage._config import MissingTablePolicy
from tests.unit.etl.doubles import UPDATE
from tests.unit.etl.engines.doubles import LakeFolder


class TestMatchedRowUpdate:
    def test_update_matched_rows_update_only(self, lake_folder: LakeFolder) -> None:
        initial = pl.DataFrame(
            {
                "id": [1, 2],
                "status": ["pending", "pending"],
                "notes": ["a", "b"],
            }
        )
        lake_folder.seed("test.orders", initial)
        writer = lake_folder.writer()

        batch = pl.LazyFrame(
            {
                "id": [1, 2],
                "status": ["done", "done"],
                "notes": ["should not change", "should not change"],
            }
        )
        spec = replace(UPDATE, table_ref=TableRef("test.orders"), update_only=("status",))
        writer.write(batch, spec, None)

        result = lake_folder.rows("test.orders").sort("id")
        assert result["status"].to_list() == ["done", "done"]
        assert result["notes"].to_list() == ["a", "b"]


class TestUnmatchedSourceRows:
    def test_update_ignores_unmatched_source_rows(self, lake_folder: LakeFolder) -> None:
        initial = pl.DataFrame({"id": [1, 2], "status": ["pending", "pending"]})
        lake_folder.seed("test.orders", initial)
        writer = lake_folder.writer()

        # id=3 has no match in the target: with upsert it would be inserted
        batch = pl.LazyFrame({"id": [2, 3], "status": ["done", "new"]})
        spec = replace(UPDATE, table_ref=TableRef("test.orders"))
        writer.write(batch, spec, None)

        result = lake_folder.rows("test.orders").sort("id")
        assert result["id"].to_list() == [1, 2]
        assert result["status"].to_list() == ["pending", "done"]
        metrics = lake_folder.last_merge_metrics("test.orders")
        assert metrics["num_target_rows_inserted"] == 0
        assert metrics["num_target_rows_updated"] == 1


class TestPartitionedUpdate:
    def test_update_multi_partition_never_inserts(self, lake_folder: LakeFolder) -> None:
        initial = pl.DataFrame(
            {
                "id": [1, 2, 3],
                "year": [2023, 2023, 2024],
                "value": [10, 20, 30],
            }
        )
        lake_folder.seed("test.events", initial)
        writer = lake_folder.writer()

        # Batch touches year=2023 (update id=1) and year=2025 (no match → ignored)
        batch = pl.LazyFrame(
            {
                "id": [1, 4],
                "year": [2023, 2025],
                "value": [99, 40],
            }
        )
        spec = replace(UPDATE, table_ref=TableRef("test.events"), partitions=("year",))
        writer.write(batch, spec, None)

        result = lake_folder.rows("test.events").sort("id")
        assert result["id"].to_list() == [1, 2, 3]
        assert result["value"].to_list() == [99, 20, 30]
        assert lake_folder.last_merge_metrics("test.events")["num_target_rows_inserted"] == 0


class TestUpdateOfMissingTable:
    def test_update_missing_table_raises(self, lake_folder: LakeFolder) -> None:
        writer = lake_folder.writer(missing_table_policy=MissingTablePolicy.CREATE)
        frame = pl.LazyFrame({"id": [1], "name": ["alice"]})
        spec = replace(UPDATE, table_ref=TableRef("test.orders"))

        with pytest.raises(SchemaNotFoundError, match="never inserts"):
            writer.write(frame, spec, None)
