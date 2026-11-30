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


class TestPolarsStreamingWrite:
    TABLE_REF = TableRef("staging.cdc_changes")

    @pytest.fixture
    def writer(self, delta_root: Path) -> PolarsTargetWriter:
        return PolarsTargetWriter(str(delta_root), missing_table_policy=MissingTablePolicy.CREATE)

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

    def test_streaming_passes_arrow_stream_to_write_deltalake(
        self,
        writer: PolarsTargetWriter,
        seed_table,
        initial_frame: pl.DataFrame,
        incoming_frame: pl.LazyFrame,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        seed_table(self.TABLE_REF, initial_frame)

        captured: dict[str, Any] = {}
        original = writer_mod.write_deltalake

        def _spy(uri: Any, data: Any, **kwargs: Any) -> None:
            captured["data"] = data
            captured["kwargs"] = kwargs
            original(uri, data, **kwargs)

        monkeypatch.setattr(writer_mod, "write_deltalake", _spy)

        spec = ReplaceBySpec(
            table_ref=self.TABLE_REF,
            columns=("year", "month"),
            streaming=True,
        )

        writer.write(incoming_frame, spec, None, streaming=False)

        data = captured["data"]
        assert not isinstance(data, pl.DataFrame)
        assert isinstance(data, pa.RecordBatchReader) or hasattr(data, "__arrow_c_stream__")

    def test_non_streaming_preserves_dataframe_path(
        self,
        writer: PolarsTargetWriter,
        seed_table,
        initial_frame: pl.DataFrame,
        incoming_frame: pl.LazyFrame,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        seed_table(self.TABLE_REF, initial_frame)

        captured: dict[str, Any] = {}
        original = writer_mod.write_deltalake

        def _spy(uri: Any, data: Any, **kwargs: Any) -> None:
            captured["data"] = data
            original(uri, data, **kwargs)

        monkeypatch.setattr(writer_mod, "write_deltalake", _spy)

        spec = ReplaceBySpec(
            table_ref=self.TABLE_REF,
            columns=("year", "month"),
            streaming=False,
        )

        writer.write(incoming_frame, spec, None, streaming=False)

        assert isinstance(captured["data"], pl.DataFrame)
