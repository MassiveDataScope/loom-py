"""``FromTable`` on a table routed to Postgres gives what the Delta table gives."""

from __future__ import annotations

import secrets
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from uuid import UUID

import polars as pl
import pytest
from adbc_driver_manager import dbapi as adbc
from polars.testing import assert_frame_equal

from loom.core.errors import InvalidType, InvalidUse
from loom.core.expr.nodes import ExprNode
from loom.core.model.redaction import Dsn
from loom.etl.declarative import Format
from loom.etl.declarative.expr._refs import col
from loom.etl.declarative.source import FromTable
from loom.etl.declarative.target import IntoFile
from loom.etl.engines.polars._postgres_connector import PostgresConnector
from loom.etl.engines.polars._table_reader import PolarsTableReader
from loom.etl.pipeline import ETLParams, ETLPipeline, ETLProcess, ETLStep
from loom.etl.runner import ETLRunner
from loom.etl.storage import (
    FilePathConfig,
    FileRoute,
    StorageConfig,
    StorageDefaults,
    StorageLocator,
    TablePathConfig,
    TableRoute,
)
from loom.testing import make

from .conftest import (
    FIRST,
    SECOND,
    Connected,
    Connectors,
    PostgresDatabase,
    Reads,
    Sale,
)

pytestmark = pytest.mark.integration


class _NoParams(ETLParams):
    pass


class _CopySale(ETLStep[_NoParams]):
    sales = FromTable(Sale).where(col("name") > "B").columns("id", "price", "line")
    target = IntoFile.from_alias("copy", format=Format.PARQUET)

    def execute(self, params: _NoParams, *, sales: pl.LazyFrame) -> pl.LazyFrame:  # type: ignore[override]
        return sales


class _Copy(ETLProcess[_NoParams]):
    steps = [_CopySale]


class _CopyPipeline(ETLPipeline[_NoParams]):
    processes = [_Copy]


class TestPostgresParity:
    def test_the_same_step_writes_the_same_frame(
        self,
        lake: Path,
        sales: PostgresDatabase,
        store_context: Connected,
        tmp_path: Path,
    ) -> None:
        routed = (make(TableRoute, name="sale", ref="", store="default"),)
        for name, tables in (("delta", ()), ("postgres", routed)):
            storage = StorageConfig(
                defaults=StorageDefaults(table_path=TablePathConfig(uri=Dsn(str(lake)))),
                tables=tables,
                files=(
                    FileRoute(
                        name="copy",
                        path=FilePathConfig(uri=Dsn(str(tmp_path / f"{name}.parquet"))),
                    ),
                ),
            )
            runner = ETLRunner.from_config(storage, config_context=store_context(sales.url))
            runner.run(_CopyPipeline, _NoParams())

        assert_frame_equal(
            pl.read_parquet(tmp_path / "delta.parquet"),
            pl.read_parquet(tmp_path / "postgres.parquet"),
            check_row_order=False,
        )

    @pytest.mark.parametrize(
        "predicate",
        [
            pytest.param(col("name") == "beta", id="eq"),
            pytest.param(col("name") != "beta", id="ne"),
            pytest.param(~(col("name") == "beta"), id="not"),
            pytest.param(col("name") > "Z", id="text-order-by-code-point"),
            pytest.param(col("name") == None, id="eq-null"),  # noqa: E711
            pytest.param(col("name").isin(["beta", None]), id="in-null"),
            pytest.param(~col("name").isin(["beta", None]), id="not-in-null"),
            pytest.param(col("name").isin([]), id="in-empty"),
            pytest.param(~col("name").isin([]), id="not-in-empty"),
            pytest.param((col("id") == 1) | (col("paid") == False), id="or"),  # noqa: E712
            pytest.param((col("id") > 1) & (col("paid") == False), id="and"),  # noqa: E712
            pytest.param(col("ref") == FIRST, id="uuid"),
            pytest.param(col("ref").isin([SECOND]), id="uuid-in"),
            pytest.param(col("ref") > FIRST, id="uuid-order"),
            pytest.param(col("price") > Decimal("1.5"), id="decimal"),
            pytest.param(col("price") == 1.5, id="decimal-float"),
            pytest.param(col("day") < datetime(2024, 3, 1, 12), id="date-datetime"),
            pytest.param(col("seen") == datetime(2024, 1, 1, 8), id="naive"),
            pytest.param(col("seen") > date(2024, 1, 1), id="naive-date"),
            pytest.param(col("sent") == datetime(2024, 1, 1, 8, tzinfo=UTC), id="aware"),
            pytest.param(col("sent") > date(2024, 1, 1), id="aware-date"),
        ],
    )
    def test_a_predicate_matches_the_rows_it_matches_on_delta(
        self, lake: Path, connector: PostgresConnector, read: Reads, predicate: ExprNode
    ) -> None:
        declaration = FromTable(Sale).where(predicate)
        delta = PolarsTableReader(StorageLocator(TablePathConfig(uri=Dsn(str(lake))).to_location()))

        from_delta = delta.read(declaration._to_spec("rows"), _NoParams()).collect()

        assert_frame_equal(read(connector, declaration), from_delta, check_row_order=False)

    def test_a_uuid_value_reads_as_its_text(
        self, connector: PostgresConnector, read: Reads
    ) -> None:
        frame = read(connector, FromTable(Sale).where(col("ref") == UUID(FIRST)).columns("id"))

        assert frame["id"].to_list() == [1]


class TestPostgresTypes:
    @pytest.mark.parametrize(
        ("sql_type", "literal", "dtype", "value"),
        [
            pytest.param(
                "numeric(30,10)",
                "12345678901234567890.1234567890",
                pl.Decimal(30, 10),
                Decimal("12345678901234567890.1234567890"),
                id="numeric",
            ),
            pytest.param(
                "numeric",
                "0.123456789012345678901234567890123456789",
                pl.String,
                "0.123456789012345678901234567890123456789",
                id="unbounded-numeric",
            ),
            pytest.param("uuid", FIRST.upper(), pl.String, FIRST, id="uuid"),
            pytest.param("jsonb", '{"b":1}', pl.String, '{"b": 1}', id="jsonb"),
            pytest.param("json", '{"b":1}', pl.String, '{"b":1}', id="json"),
            pytest.param("inet", "10.0.0.1/24", pl.String, "10.0.0.1/24", id="inet"),
            pytest.param("money", "12.50", pl.String, "12.50", id="money"),
            pytest.param("mood", "ok", pl.String, "ok", id="enum"),
            pytest.param("uuid[]", f"{{{FIRST}}}", pl.List(pl.String), [FIRST], id="uuid-array"),
            pytest.param(
                "timestamptz",
                "2024-01-01 10:00+02",
                pl.Datetime("us", "UTC"),
                datetime(2024, 1, 1, 8, tzinfo=UTC),
                id="timestamptz",
            ),
        ],
    )
    def test_reads_a_postgres_type(
        self,
        connector: PostgresConnector,
        read: Reads,
        sales: PostgresDatabase,
        sql_type: str,
        literal: str,
        dtype: pl.DataType,
        value: object,
    ) -> None:
        table = f"t_{secrets.token_hex(4)}"
        sales.execute(
            "DO $$ BEGIN CREATE TYPE mood AS ENUM ('ok'); "
            "EXCEPTION WHEN duplicate_object THEN NULL; END $$",
            f"CREATE TABLE {table} (v {sql_type})",
            f"INSERT INTO {table} VALUES ('{literal}')",
        )

        frame = read(connector, FromTable(table))

        assert (frame.schema["v"], frame["v"].to_list()) == (dtype, [value])

    def test_refuses_an_interval_column(
        self, connector: PostgresConnector, read: Reads, sales: PostgresDatabase
    ) -> None:
        sales.execute("CREATE TABLE span (length interval)")

        with pytest.raises(InvalidType, match="'span': column 'length' is an interval"):
            read(connector, FromTable("span"))


class TestRowSecurity:
    def test_fails_instead_of_returning_fewer_rows(
        self, filtered_store: PostgresConnector, read: Reads
    ) -> None:
        with pytest.raises(InvalidUse, match="'guarded': a row-level security policy"):
            read(filtered_store, FromTable("guarded"))

    def test_a_wrong_password_is_not_in_the_error(
        self, sales: PostgresDatabase, connect: Connectors, read: Reads
    ) -> None:
        connector = connect(sales.url.set(password="s3cret-wrong"))

        with pytest.raises(adbc.OperationalError) as failure:
            read(connector, FromTable("sale"))

        assert "s3cret-wrong" not in str(failure.value)
