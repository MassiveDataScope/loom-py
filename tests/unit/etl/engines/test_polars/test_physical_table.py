"""The physical Delta table a Polars write opens once and reads from."""

from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import polars as pl
import pyarrow as pa
import pytest
from deltalake import write_deltalake

from loom.core.errors import InvalidType
from loom.etl.declarative.expr._refs import TableRef
from loom.etl.engines.polars._schema import PolarsPhysicalTable
from loom.etl.schema import SchemaNotFoundError
from loom.etl.storage import CatalogLocation, PathLocation

_ROWS = pl.DataFrame({"id": [1, 2], "year": [2024, 2024], "amount": [10.0, 20.0]})


def _table(uri: str, storage_options: dict[str, str] | None = None) -> PolarsPhysicalTable:
    location = PathLocation(uri=uri, storage_options=storage_options or {})
    return PolarsPhysicalTable(TableRef("staging.orders"), location)


@pytest.fixture
def stored(tmp_path: Path) -> PolarsPhysicalTable:
    """The physical table of a stored table holding ``_ROWS``, partitioned by year."""
    write_deltalake(str(tmp_path), _ROWS, partition_by=["year"])
    return _table(str(tmp_path))


class TestCatalogTable:
    def test_a_catalog_location_is_refused(self) -> None:
        with pytest.raises(InvalidType, match="'main.raw.orders'"):
            PolarsPhysicalTable.of(TableRef("raw.orders"), CatalogLocation("main.raw.orders"))


class TestAbsentTable:
    def test_an_absent_table_does_not_exist(self, tmp_path: Path) -> None:
        assert not _table(str(tmp_path / "missing")).exists()

    def test_an_absent_table_has_no_delta_table(self, tmp_path: Path) -> None:
        with pytest.raises(SchemaNotFoundError, match="does not exist"):
            _table(str(tmp_path / "missing")).delta_table()


class TestStoredTable:
    def test_its_schema_holds_the_stored_columns(self, stored: PolarsPhysicalTable) -> None:
        assert dict(stored.schema().schema) == dict(_ROWS.schema)

    def test_its_partition_columns_are_the_stored_ones(self, stored: PolarsPhysicalTable) -> None:
        assert stored.partition_columns() == ("year",)

    def test_a_scan_reads_the_stored_rows(self, stored: PolarsPhysicalTable) -> None:
        assert stored.scan().sort("id").collect().equals(_ROWS)

    def test_the_last_commit_is_the_one_that_wrote_it(self, stored: PolarsPhysicalTable) -> None:
        commit = stored.load_last_commit()

        assert (commit.version, commit.operation, commit.rows) == (0, "WRITE", _ROWS.height)

    def test_a_refresh_sees_a_commit_made_after_the_open(
        self, stored: PolarsPhysicalTable, tmp_path: Path
    ) -> None:
        stored.exists()
        write_deltalake(str(tmp_path), _ROWS, mode="append")

        stored.refresh()

        assert stored.scan().collect().height == 2 * _ROWS.height


_STORED_TYPES: tuple[tuple[str, pa.Array, pl.DataType], ...] = (
    ("byte", pa.array([1], pa.int8()), pl.Int8()),
    ("short", pa.array([1], pa.int16()), pl.Int16()),
    ("integer", pa.array([1], pa.int32()), pl.Int32()),
    ("long", pa.array([1], pa.int64()), pl.Int64()),
    ("float", pa.array([1.0], pa.float32()), pl.Float32()),
    ("double", pa.array([1.0], pa.float64()), pl.Float64()),
    ("boolean", pa.array([True]), pl.Boolean()),
    ("string", pa.array(["x"]), pl.String()),
    ("binary", pa.array([b"x"]), pl.Binary()),
    ("date", pa.array([date(2026, 1, 1)]), pl.Date()),
    (
        "timestamp",
        pa.array([datetime(2026, 1, 1)], pa.timestamp("us", "UTC")),
        pl.Datetime("us", "UTC"),
    ),
    ("timestamp_ntz", pa.array([datetime(2026, 1, 1)], pa.timestamp("us")), pl.Datetime("us")),
    ("decimal", pa.array([Decimal("1.50")], pa.decimal128(10, 2)), pl.Decimal(10, 2)),
    ("array", pa.array([[1]], pa.list_(pa.int64())), pl.List(pl.Int64())),
    ("struct", pa.array([{"a": 1, "z": "q"}]), pl.Struct({"a": pl.Int64(), "z": pl.String()})),
    (
        "map",
        pa.array([[("k", 1)]], pa.map_(pa.string(), pa.int64())),
        pl.List(pl.Struct({"key": pl.String(), "value": pl.Int64()})),
    ),
)


@pytest.fixture(scope="module")
def typed(tmp_path_factory: pytest.TempPathFactory) -> PolarsPhysicalTable:
    """The physical table of a stored table with one column of each Delta type."""
    uri = str(tmp_path_factory.mktemp("typed"))
    write_deltalake(uri, pa.table({name: values for name, values, _ in _STORED_TYPES}))
    return _table(uri)


class TestStoredTypes:
    @pytest.mark.parametrize(
        ("column", "dtype"),
        [(name, dtype) for name, _, dtype in _STORED_TYPES],
        ids=[name for name, _, _ in _STORED_TYPES],
    )
    def test_a_stored_delta_type_reads_as_its_polars_dtype(
        self, typed: PolarsPhysicalTable, column: str, dtype: pl.DataType
    ) -> None:
        assert typed.schema().schema[column] == dtype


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
