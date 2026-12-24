"""Characterize how a Polars read applies overlapping source declarations."""

from datetime import date
from pathlib import Path

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from loom.etl.declarative import Format
from loom.etl.declarative.source import FileSourceSpec, JsonColumnSpec
from loom.etl.engines.polars._declared_read import PolarsDeclaredRead
from loom.etl.engines.polars._reader import PolarsSourceReader
from loom.etl.schema import ColumnSchema, LoomDtype
from loom.testing import make
from tests.unit.etl.doubles import lake


class TestDeclaredRead:
    @pytest.mark.parametrize(
        "frame",
        [pl.DataFrame({"id": [1]}), pl.DataFrame({"id": [1]}).lazy()],
        ids=["eager", "lazy"],
    )
    def test_empty_declaration_returns_the_same_frame(
        self, frame: pl.DataFrame | pl.LazyFrame
    ) -> None:

        assert make(PolarsDeclaredRead).apply(frame) is frame

    def test_reads_iso_text_as_the_declared_date(self) -> None:
        declared = make(
            PolarsDeclaredRead, schema=(make(ColumnSchema, name="day", dtype=LoomDtype.DATE),)
        )

        result = declared.apply(pl.DataFrame({"day": ["2024-01-31", None]}).lazy()).collect()

        assert_frame_equal(result, pl.DataFrame({"day": [date(2024, 1, 31), None]}))

    def test_decodes_a_column_after_its_schema_cast(self, tmp_path: Path) -> None:
        path = tmp_path / "events.parquet"
        pl.DataFrame({"payload": ["001"]}).write_parquet(path)
        spec = make(
            FileSourceSpec,
            alias="events",
            path=str(path),
            format=Format.PARQUET,
            schema=(make(ColumnSchema, name="payload", dtype=LoomDtype.INT64),),
            json_columns=(make(JsonColumnSpec, column="payload", frame_type=LoomDtype.FLOAT64),),
        )

        result = PolarsSourceReader(lake(tmp_path)).read(spec, None).collect()

        assert_frame_equal(result, pl.DataFrame({"payload": [1.0]}, schema={"payload": pl.Float64}))
