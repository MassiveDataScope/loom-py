from __future__ import annotations

from pathlib import Path
from typing import Any

import polars as pl
import pyarrow as pa
import pytest

from loom.etl.declarative.expr._refs import TableRef
from loom.etl.declarative.target import (
    ReplaceBySpec,
)
from loom.etl.engines.polars import _writer as writer_mod
from loom.etl.engines.polars._writer import PolarsTargetWriter
from loom.etl.storage._config import MissingTablePolicy
from tests.unit.etl.doubles import lake


class TestPolarsStreamingWrite:
    TABLE_REF = TableRef("staging.cdc_changes")

    @pytest.fixture
    def writer(self, delta_root: Path) -> PolarsTargetWriter:
        return PolarsTargetWriter(lake(delta_root), missing_table_policy=MissingTablePolicy.CREATE)

    @pytest.fixture
    def initial_frame(self) -> pl.DataFrame:
        return pl.DataFrame(
            {
                "id": [0],
                "year": [2025],
                "month": [12],
                "value": [0.0],
            }
        )

    @pytest.fixture
    def incoming_frame(self) -> pl.LazyFrame:
        return pl.LazyFrame(
            {
                "id": [1, 2, 3, 4],
                "year": [2026, 2026, 2026, 2026],
                "month": [1, 1, 2, 2],
                "value": [10.0, 20.0, 30.0, 40.0],
            }
        )

    @pytest.fixture
    def written(self, monkeypatch: pytest.MonkeyPatch) -> list[Any]:
        """The data each ``write_deltalake`` call receives, in order; the write still runs."""
        received: list[Any] = []
        original = writer_mod.write_deltalake

        def _spy(table: Any, data: Any, **kwargs: Any) -> None:
            received.append(data)
            original(table, data, **kwargs)

        monkeypatch.setattr(writer_mod, "write_deltalake", _spy)
        return received

    def test_streaming_passes_arrow_stream_to_write_deltalake(
        self,
        writer: PolarsTargetWriter,
        seed_table,
        initial_frame: pl.DataFrame,
        incoming_frame: pl.LazyFrame,
        written: list[Any],
    ) -> None:
        seed_table(self.TABLE_REF, initial_frame)
        spec = ReplaceBySpec(
            table_ref=self.TABLE_REF,
            columns=("year", "month"),
            streaming=True,
        )

        writer.write(incoming_frame, spec, None, streaming=False)

        [data] = written
        assert not isinstance(data, pl.DataFrame)
        assert isinstance(data, pa.RecordBatchReader) or hasattr(data, "__arrow_c_stream__")

    def test_non_streaming_preserves_dataframe_path(
        self,
        writer: PolarsTargetWriter,
        seed_table,
        initial_frame: pl.DataFrame,
        incoming_frame: pl.LazyFrame,
        written: list[Any],
    ) -> None:
        seed_table(self.TABLE_REF, initial_frame)
        spec = ReplaceBySpec(
            table_ref=self.TABLE_REF,
            columns=("year", "month"),
            streaming=False,
        )

        writer.write(incoming_frame, spec, None, streaming=False)

        [data] = written
        assert isinstance(data, pl.DataFrame)
