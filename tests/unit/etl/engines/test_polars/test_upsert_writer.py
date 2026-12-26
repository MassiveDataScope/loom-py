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
