"""What ``upsert`` does on a Postgres table that a Delta table has no say in."""

from __future__ import annotations

import logging
import traceback
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from typing import Annotated

import polars as pl
import pytest

from loom.core.errors import InvalidType, InvalidUse, InvalidValue
from loom.core.model import BaseModel, ColumnField
from loom.core.model.enums import ServerOnUpdate
from loom.core.model.types import DateTime
from loom.etl.declarative.expr._refs import col
from loom.etl.declarative.source import FromTable
from loom.etl.declarative.target import IntoTable
from loom.etl.engines.polars._postgres_connector import PostgresConnector
from loom.etl.event import ETLEvent
from loom.etl.schema import SchemaNotFoundError
from tests.helpers.loggers import CapturedLog

from ..conftest import PostgresDatabase
from .conftest import Reads, Sale, Tables, Upserts, Writes

pytestmark = pytest.mark.integration

_TICKET = "id bigint PRIMARY KEY, status text, notes text"


class _Stamped(BaseModel):
    __tablename__ = "stamped"
    id: Annotated[int, ColumnField(primary_key=True)]
    status: str
    changed: datetime | None = ColumnField(
        DateTime(tz=True), server_onupdate=ServerOnUpdate.NOW, default=None
    )


class _ModelledSale(Sale):
    __tablename__ = "sale_modelled"


class TestTargetTable:
    def test_a_missing_table_is_not_created(
        self, sales: PostgresDatabase, write: Writes, upsert: Upserts
    ) -> None:
        target = upsert("absent")
        batch = pl.DataFrame({"id": [1]})

        with pytest.raises(SchemaNotFoundError, match="never creates"):
            write(target, batch)

        assert sales.query("SELECT to_regclass('absent') IS NULL") == [(True,)]

    @pytest.mark.parametrize(
        ("columns", "index"),
        [
            pytest.param("id int, other int", None, id="no-constraint"),
            pytest.param("id int, other int, PRIMARY KEY (id, other)", None, id="part-of-a-key"),
            pytest.param(
                "id int, other int",
                "CREATE UNIQUE INDEX ON {table} (id) WHERE other > 0",
                id="partial-index",
            ),
        ],
    )
    def test_keys_must_be_unique(
        self,
        sales: PostgresDatabase,
        table: Tables,
        write: Writes,
        columns: str,
        index: str | None,
        upsert: Upserts,
    ) -> None:
        name = table(columns)
        if index:
            sales.execute(index.format(table=name))
        target = upsert(name)
        batch = pl.DataFrame({"id": [1]})

        with pytest.raises(InvalidValue, match=rf"'{name}': the upsert keys \(id\) match no"):
            write(target, batch)

    def test_an_interval_column_is_refused(
        self, table: Tables, write: Writes, upsert: Upserts
    ) -> None:
        name = table("id int PRIMARY KEY, length interval")
        target = upsert(name)
        batch = pl.DataFrame({"id": [1], "length": ["1 day"]})

        with pytest.raises(InvalidType, match="column 'length' is an interval"):
            write(target, batch)

    def test_a_row_level_security_policy_refuses_the_write(
        self, filtered_writer: PostgresConnector, write: Writes, upsert: Upserts
    ) -> None:
        target = upsert("walled")
        batch = pl.DataFrame({"id": [1]})

        with pytest.raises(InvalidUse, match="'walled': a row-level security policy"):
            write(target, batch, into=filtered_writer)


class TestColumns:
    def test_a_column_the_frame_lacks_keeps_its_value_or_takes_its_default(
        self, sales: PostgresDatabase, table: Tables, write: Writes, upsert: Upserts
    ) -> None:
        name = table(
            "id int PRIMARY KEY, status text, notes text DEFAULT 'none'", "(1, 'old', 'kept')"
        )

        write(upsert(name), pl.DataFrame({"id": [1, 2], "status": ["new", "new"]}))

        assert sales.query(f"SELECT * FROM {name} ORDER BY id") == [
            (1, "new", "kept"),
            (2, "new", "none"),
        ]

    def test_a_generated_column_is_never_written(
        self, sales: PostgresDatabase, table: Tables, write: Writes, upsert: Upserts
    ) -> None:
        name = table("id int PRIMARY KEY, twice int GENERATED ALWAYS AS (id * 2) STORED")

        write(upsert(name), pl.DataFrame({"id": [4], "twice": [99]}))

        assert sales.query(f"SELECT * FROM {name}") == [(4, 8)]

    def test_update_only_refuses_a_column_the_frame_lacks(
        self, table: Tables, write: Writes, upsert: Upserts
    ) -> None:
        name = table(_TICKET)
        target = upsert(name, update_only=("notes",))
        batch = pl.DataFrame({"id": [1]})

        with pytest.raises(InvalidValue, match="update_only names notes"):
            write(target, batch)

    def test_on_update_now_stamps_only_the_rows_that_change(
        self, sales: PostgresDatabase, write: Writes
    ) -> None:
        sales.execute(
            "CREATE TABLE stamped (id int PRIMARY KEY, status text, changed timestamptz)",
            "INSERT INTO stamped VALUES (1, 'old'), (2, 'same')",
        )

        write(
            IntoTable(_Stamped).upsert(keys=("id",)),
            pl.DataFrame({"id": [1, 2], "status": ["new", "same"]}),
        )

        assert sales.query("SELECT id, changed IS NOT NULL FROM stamped ORDER BY id") == [
            (1, True),
            (2, False),
        ]


class TestRows:
    @pytest.mark.parametrize(
        "batch",
        [
            pytest.param(
                pl.DataFrame({"id": [1, 2], "doc": ['{"a": 1}', None], "gone": [False, True]}),
                id="json-and-flagged",
            ),
            pytest.param(pl.DataFrame({"id": [1], "gone": [False]}), id="keys-only"),
        ],
    )
    def test_a_rerun_changes_no_row(
        self,
        sales: PostgresDatabase,
        table: Tables,
        write: Writes,
        batch: pl.DataFrame,
        upsert: Upserts,
    ) -> None:
        name = table("id int PRIMARY KEY, doc json", "(2, NULL)")
        write(upsert(name, delete_flag="gone"), batch)
        before = sales.versions(name)

        write(upsert(name, delete_flag="gone"), batch)

        assert sales.versions(name) == before

    def test_a_null_key_matches_nothing(
        self, sales: PostgresDatabase, table: Tables, write: Writes, upsert: Upserts
    ) -> None:
        name = table("id int UNIQUE, status text", "(NULL, 'stored')")
        batch = pl.DataFrame({"id": [None, None], "status": ["a", "b"], "gone": [True, False]})

        write(upsert(name, delete_flag="gone"), batch.with_columns(pl.col("id").cast(pl.Int32)))

        assert sales.query(f"SELECT status FROM {name} ORDER BY status") == [
            ("b",),
            ("stored",),
        ]

    def test_the_rows_are_computed_with_no_lock_on_the_table(
        self, sales: PostgresDatabase, table: Tables, write: Writes, upsert: Upserts
    ) -> None:
        name = table(_TICKET)
        held: list[object] = []

        def compute(frame: pl.DataFrame) -> pl.DataFrame:
            held.extend(sales.query(f"SELECT 1 FROM pg_locks WHERE relation = '{name}'::regclass"))
            return frame

        write(upsert(name), pl.LazyFrame({"id": [1]}).map_batches(compute))

        assert (held, sales.query(f"SELECT id FROM {name}")) == ([], [(1,)])

    def test_a_failure_in_the_merge_restores_the_deleted_rows(
        self, sales: PostgresDatabase, table: Tables, write: Writes, upsert: Upserts
    ) -> None:
        name = table("id int PRIMARY KEY, units int CHECK (units > 0)", "(1, 5)")
        batch = pl.DataFrame({"id": [1, 2], "units": [5, -1], "gone": [True, False]})
        target = upsert(name, delete_flag="gone")

        with pytest.raises(
            InvalidValue, match=f"'{name}': .* violates check constraint"
        ) as refused:
            write(target, batch)

        assert "-1" not in "".join(traceback.format_exception(refused.value))
        assert sales.query(f"SELECT * FROM {name}") == [(1, 5)]

    @pytest.mark.parametrize(
        ("column", "message"),
        [
            pytest.param("varchar(2)", "value too long", id="too-long"),
            pytest.param("uuid", "invalid input syntax for type uuid", id="not-a-uuid"),
        ],
    )
    def test_a_text_its_column_cannot_hold_is_refused_and_not_shown(
        self, table: Tables, write: Writes, upsert: Upserts, column: str, message: str
    ) -> None:
        name = table(f"id int PRIMARY KEY, code {column}")
        batch = pl.DataFrame({"id": [1], "code": ["s3cret"]})
        target = upsert(name)

        with pytest.raises(InvalidValue, match=f"'{name}': {message}") as refused:
            write(target, batch)

        assert "s3cret" not in "".join(traceback.format_exception(refused.value))

    def test_no_rows_write_nothing_and_are_logged(
        self, caplog: pytest.LogCaptureFixture, table: Tables, write: Writes, upsert: Upserts
    ) -> None:
        name = table(_TICKET)

        with caplog.at_level(logging.WARNING):
            write(upsert(name), pl.DataFrame({"id": []}, schema={"id": pl.Int64}))

        assert ETLEvent.WRITE_PRODUCED_NO_ROWS in CapturedLog(caplog).messages

    def test_concurrent_upserts_of_the_same_keys_both_succeed(
        self, sales: PostgresDatabase, table: Tables, write: Writes, upsert: Upserts
    ) -> None:
        name = table(_TICKET)
        ids = list(range(5_000))
        batches = [
            pl.DataFrame({"id": ids, "status": ["a"] * len(ids)}),
            pl.DataFrame({"id": ids[::-1], "status": ["b"] * len(ids)}),
        ]

        with ThreadPoolExecutor(max_workers=2) as pool:
            list(pool.map(lambda batch: write(upsert(name), batch), batches))

        assert sales.query(f"SELECT count(*) FROM {name}") == [(5_000,)]


class TestTypes:
    def test_what_is_read_without_a_model_is_written_back_exactly(
        self,
        sales: PostgresDatabase,
        connector: PostgresConnector,
        read: Reads,
        write: Writes,
        upsert: Upserts,
    ) -> None:
        sales.execute("CREATE TABLE sale_copy (LIKE sale INCLUDING ALL)")

        write(upsert("sale_copy"), read(connector, FromTable("sale")))

        rows = "SELECT to_jsonb(t)::text FROM {} AS t ORDER BY id"
        assert sales.query(rows.format("sale_copy")) == sales.query(rows.format("sale"))

    def test_what_is_read_with_a_model_is_written_back_exactly_and_once(
        self,
        sales: PostgresDatabase,
        connector: PostgresConnector,
        read: Reads,
        write: Writes,
    ) -> None:
        sales.execute("CREATE TABLE sale_modelled (LIKE sale INCLUDING ALL)")
        filled = read(connector, FromTable(Sale).where(col("id") < 3))
        target = IntoTable(_ModelledSale).upsert()
        write(target, filled)
        before = sales.versions("sale_modelled")

        write(target, filled)

        assert read(connector, FromTable(_ModelledSale)).sort("id").equals(filled.sort("id"))
        assert sales.versions("sale_modelled") == before
