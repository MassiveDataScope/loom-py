"""Integration tests for PolarsTargetWriter UPSERT/MERGE.

Requires polars and deltalake.  The module is skipped automatically when
either is absent (see conftest.py).
"""

from __future__ import annotations

from dataclasses import replace

import polars as pl

from loom.etl.declarative.expr._refs import TableRef
from loom.etl.storage._config import MissingTablePolicy
from tests.unit.etl.doubles import UPSERT
from tests.unit.etl.engines.doubles import LakeFolder


class TestUpsertCreatesTheTable:
    def test_upsert_first_run_creates_table(self, lake_folder: LakeFolder) -> None:
        writer = lake_folder.writer(missing_table_policy=MissingTablePolicy.CREATE)
        frame = pl.LazyFrame({"id": [1, 2], "name": ["alice", "bob"]})
        spec = replace(UPSERT, table_ref=TableRef("test.orders"))

        writer.write(frame, spec, None)

        result = lake_folder.rows("test.orders")
        assert sorted(result["id"].to_list()) == [1, 2]


class TestUpsertUpdatesMatchedRows:
    def test_upsert_updates_matched_rows(self, lake_folder: LakeFolder) -> None:
        initial = pl.DataFrame({"id": [1, 2], "status": ["pending", "pending"]})
        lake_folder.seed("test.orders", initial)
        writer = lake_folder.writer()

        batch = pl.LazyFrame({"id": [2, 3], "status": ["done", "new"]})
        spec = replace(UPSERT, table_ref=TableRef("test.orders"))
        writer.write(batch, spec, None)

        result = lake_folder.rows("test.orders").sort("id")
        assert result["id"].to_list() == [1, 2, 3]
        assert result["status"].to_list() == ["pending", "done", "new"]


class TestUpsertNeverUpdate:
    def test_upsert_never_update_preserves_column(self, lake_folder: LakeFolder) -> None:
        initial = pl.DataFrame(
            {
                "id": [1],
                "status": ["pending"],
                "created_at": ["2024-01-01"],
            }
        )
        lake_folder.seed("test.orders", initial)
        writer = lake_folder.writer()

        batch = pl.LazyFrame(
            {
                "id": [1],
                "status": ["done"],
                "created_at": ["9999-99-99"],
            }
        )
        spec = replace(UPSERT, table_ref=TableRef("test.orders"), never_update=("created_at",))
        writer.write(batch, spec, None)

        result = lake_folder.rows("test.orders")
        assert result["status"].to_list() == ["done"]
        assert result["created_at"].to_list() == ["2024-01-01"]


class TestUpsertUpdateOnly:
    def test_upsert_update_only_updates_only_listed_columns(self, lake_folder: LakeFolder) -> None:
        initial = pl.DataFrame(
            {
                "id": [1],
                "status": ["pending"],
                "notes": ["original"],
            }
        )
        lake_folder.seed("test.orders", initial)
        writer = lake_folder.writer()

        batch = pl.LazyFrame(
            {
                "id": [1],
                "status": ["done"],
                "notes": ["should not change"],
            }
        )
        spec = replace(UPSERT, table_ref=TableRef("test.orders"), update_only=("status",))
        writer.write(batch, spec, None)

        result = lake_folder.rows("test.orders")
        assert result["status"].to_list() == ["done"]
        assert result["notes"].to_list() == ["original"]


class TestUpsertAcrossPartitions:
    def test_upsert_multi_partition_merges_correctly(self, lake_folder: LakeFolder) -> None:
        initial = pl.DataFrame(
            {
                "id": [1, 2, 3],
                "year": [2023, 2023, 2024],
                "value": [10, 20, 30],
            }
        )
        lake_folder.seed("test.events", initial)
        writer = lake_folder.writer()

        # Batch touches year=2023 (update id=1) and year=2025 (insert id=4)
        batch = pl.LazyFrame(
            {
                "id": [1, 4],
                "year": [2023, 2025],
                "value": [99, 40],
            }
        )
        spec = replace(UPSERT, table_ref=TableRef("test.events"), partitions=("year",))
        writer.write(batch, spec, None)

        result = lake_folder.rows("test.events").sort("id")
        assert result["id"].to_list() == [1, 2, 3, 4]
        assert result["value"].to_list() == [99, 20, 30, 40]


class TestUpsertInsertsNewRows:
    def test_upsert_inserts_new_rows_without_affecting_existing(
        self, lake_folder: LakeFolder
    ) -> None:
        initial = pl.DataFrame({"id": [1], "name": ["alice"]})
        lake_folder.seed("test.users", initial)
        writer = lake_folder.writer()

        batch = pl.LazyFrame({"id": [2], "name": ["bob"]})
        spec = replace(UPSERT, table_ref=TableRef("test.users"))
        writer.write(batch, spec, None)

        result = lake_folder.rows("test.users")
        assert sorted(result["id"].to_list()) == [1, 2]
        assert set(result.columns) == {"id", "name"}
