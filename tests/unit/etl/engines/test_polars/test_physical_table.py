"""The physical Delta table a Polars write opens once and reads from."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import polars as pl
import pytest
from deltalake import write_deltalake

from loom.etl.declarative.expr._refs import TableRef
from loom.etl.engines.polars._schema import PolarsPhysicalTable
from loom.etl.schema import SchemaNotFoundError
from loom.etl.storage import PathTarget, TableLocation

_ROWS = pl.DataFrame({"id": [1, 2], "year": [2024, 2024], "amount": [10.0, 20.0]})


def _table(uri: str, storage_options: dict[str, str] | None = None) -> PolarsPhysicalTable:
    location = TableLocation(uri=uri, storage_options=storage_options or {})
    return PolarsPhysicalTable(PathTarget(TableRef("staging.orders"), location))


@pytest.fixture
def stored(tmp_path: Path) -> PolarsPhysicalTable:
    """The physical table of a stored table holding ``_ROWS``, partitioned by year."""
    write_deltalake(str(tmp_path), _ROWS, partition_by=["year"])
    return _table(str(tmp_path))


class TestAbsentTable:
    def test_an_absent_table_does_not_exist(self, tmp_path: Path) -> None:
        assert not _table(str(tmp_path / "missing")).exists()

    def test_an_absent_table_has_no_delta_table(self, tmp_path: Path) -> None:
        with pytest.raises(SchemaNotFoundError, match="does not exist"):
            _ = _table(str(tmp_path / "missing")).delta_table


class TestStoredTable:
    def test_its_schema_holds_the_stored_columns(self, stored: PolarsPhysicalTable) -> None:
        assert dict(stored.schema().schema) == dict(_ROWS.schema)

    def test_its_partition_columns_are_the_stored_ones(self, stored: PolarsPhysicalTable) -> None:
        assert stored.partition_columns() == ("year",)

    def test_a_scan_reads_the_stored_rows(self, stored: PolarsPhysicalTable) -> None:
        assert stored.scan().sort("id").collect().equals(_ROWS)

    def test_the_last_commit_is_the_one_that_wrote_it(self, stored: PolarsPhysicalTable) -> None:
        assert stored.load_last_commit()[0] == 0

    def test_a_refresh_sees_a_commit_made_after_the_open(
        self, stored: PolarsPhysicalTable, tmp_path: Path
    ) -> None:
        stored.exists()
        write_deltalake(str(tmp_path), _ROWS, mode="append")

        stored.refresh()

        assert stored.scan().collect().height == 2 * _ROWS.height


class TestOpen:
    def test_the_table_opens_with_the_location_storage_options(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        opened_with: list[dict[str, str] | None] = []

        def _record_open(_uri: str, storage_options: dict[str, str] | None = None) -> Any:
            opened_with.append(storage_options)

        monkeypatch.setattr("loom.etl.engines.polars._schema.DeltaTable", _record_open)
        options = {"databricks_workspace_url": "https://dbc.example"}

        _table("uc://main.raw.orders", options).exists()

        assert opened_with == [options]
