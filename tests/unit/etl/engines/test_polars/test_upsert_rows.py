"""The source rows of one Polars upsert with no delete flag."""

from __future__ import annotations

import polars as pl

from loom.etl.engines.polars._schema import PolarsPhysicalSchema
from loom.etl.engines.polars._upsert_rows import UpsertRows
from loom.testing import make
from tests.unit.etl.doubles import UPSERT


class TestUpsertRowsWithoutDeleteFlag:
    def test_every_source_row_is_inserted_and_collected_as_the_schema(self) -> None:
        frame = pl.LazyFrame({"id": [1, 2]}, schema={"id": pl.Int32})
        rows = UpsertRows(frame, UPSERT)
        schema = make(PolarsPhysicalSchema, schema=pl.Schema({"id": pl.Int64}))

        written = (rows.rows_to_insert().collect(), rows.collect_as(schema))

        assert [part.to_dict(as_series=False) for part in written] == [{"id": [1, 2]}] * 2
        assert written[1].schema == pl.Schema({"id": pl.Int64})
