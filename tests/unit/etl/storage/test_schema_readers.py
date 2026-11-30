"""Unit tests for the physical Delta table a Polars write reads."""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest
from deltalake import write_deltalake

from loom.etl.declarative.expr._refs import TableRef
from loom.etl.engines.polars._schema import PolarsPhysicalTable
from loom.etl.storage import PathTarget, TableLocation


def _table(uri: str, storage_options: dict[str, str] | None = None) -> PolarsPhysicalTable:
    location = TableLocation(uri=uri, storage_options=storage_options or {})
    return PolarsPhysicalTable(PathTarget(TableRef("staging.orders"), location))


class TestPolarsPhysicalTable:
    def test_a_missing_table_does_not_exist(self, tmp_path: Path) -> None:
        table = _table(str(tmp_path / "missing"))

        assert not table.exists()

    def test_a_stored_table_reads_its_columns_and_partitions(self, tmp_path: Path) -> None:
        write_deltalake(
            str(tmp_path),
            pl.DataFrame({"id": [1, 2], "year": [2024, 2024], "amount": [10.0, 20.0]}),
            partition_by=["year"],
        )
        table = _table(str(tmp_path))

        read = (dict(table.schema().schema), table.partition_columns())

        assert read == ({"id": pl.Int64, "year": pl.Int64, "amount": pl.Float64}, ("year",))

    def test_the_table_is_opened_once_with_the_location_storage_options(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        opens: list[tuple[str, dict[str, str] | None]] = []

        class _FakeSchema:
            def json(self) -> dict[str, object]:
                return {"type": "struct", "fields": [{"name": "id", "type": "long"}]}

        class _FakeMetadata:
            partition_columns = ["year"]

        class _FakeDeltaTable:
            def __init__(self, uri: str, storage_options: dict[str, str] | None = None) -> None:
                opens.append((uri, storage_options))

            def schema(self) -> _FakeSchema:
                return _FakeSchema()

            def metadata(self) -> _FakeMetadata:
                return _FakeMetadata()

        monkeypatch.setattr("loom.etl.engines.polars._schema.DeltaTable", _FakeDeltaTable)
        options = {"databricks_workspace_url": "https://dbc.example"}
        table = _table("uc://main.raw.orders", options)

        _ = (table.exists(), table.schema(), table.partition_columns())

        assert opens == [("uc://main.raw.orders", options)]
