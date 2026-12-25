"""``FromTable`` over a routed MongoDB collection: names, filters and absent fields."""

from __future__ import annotations

import logging
from collections.abc import Callable
from contextlib import nullcontext
from datetime import date, datetime
from decimal import Decimal
from typing import Any

import pytest
from bson import ObjectId
from polars.testing import assert_frame_equal

from loom.core.errors import InvalidUse, InvalidValue
from loom.core.model import BaseModel, ColumnField
from loom.core.model.types import Numeric
from loom.etl.declarative.expr import col
from loom.etl.declarative.source import FromTable
from loom.etl.declarative.source._from_mongo import FromMongo
from loom.etl.engines.polars.sources._mongo import MongoSourceReader
from loom.etl.engines.polars.sources._mongo_table import MongoTableReader
from loom.etl.event import ETLEvent, ETLKey
from loom.etl.schema._schema import ColumnSchema, LoomDtype
from loom.stores.mongo import MongoCollection
from tests.helpers.loggers import CapturedLog
from tests.unit.etl.engines.test_polars.sources._doubles import FakeMongoClient, _FakeDatabase

from .conftest import TableReads

_HEX = "65f0000000000000000000a1"


class Incidence(BaseModel):
    __tablename__ = "incidences"
    __table__ = MongoCollection(
        rename="camel",
        field_names={"year": ("year", "model_year")},
    )
    id: str = ColumnField(primary_key=True)
    car_license: str | None = ColumnField()
    year: int | None = ColumnField()


class Visit(BaseModel):
    __tablename__ = "visit"
    __table__ = MongoCollection(normalize_extended_json=True)
    id: str = ColumnField(primary_key=True)
    day: date | None = ColumnField()
    seen: datetime | None = ColumnField()
    note: str | None = ColumnField()
    price: Decimal | None = ColumnField(Numeric(precision=12, scale=2))


class _LakeNamed:
    _id: str
    day: date
    seen: datetime
    note: str


class TestMongoTableReader:
    def test_only_the_stored_names_of_the_columns_are_requested(
        self, read_table: TableReads, table_client: FakeMongoClient
    ) -> None:
        read_table(FromTable(Incidence).columns("year"))

        cursor = table_client["app"]["incidences"].cursor
        assert cursor is not None
        assert cursor.projection_used == {"year": 1, "model_year": 1, "_id": 0}

    def test_the_collections_override_of_the_store_names_the_collection(
        self, read_table: TableReads
    ) -> None:
        frame = read_table(
            FromTable(Incidence).columns("id"),
            [{"_id": "a"}],
            collections={"Incidence": "claims"},
        )

        assert frame.to_dicts() == [{"id": "a"}]

    def test_reads_the_same_values_as_from_mongo(self, read_table: TableReads) -> None:
        documents = [
            {
                "_id": ObjectId(_HEX),
                "day": {"$date": "2024-01-01T00:00:00Z"},
                "seen": datetime(2024, 1, 1, 8),
                "note": {"at": {"$date": "2024-01-01T00:00:00Z"}, "by": {"$oid": _HEX}},
            }
        ]
        legacy = (
            FromMongo("visit").with_schema(_LakeNamed).normalize_extended_json()._to_spec("visit")
        )
        reader = MongoSourceReader(FakeMongoClient({"app": {"visit": documents}}), "app")

        frame = read_table(FromTable(Visit).columns("id", "day", "seen", "note"), documents)

        assert_frame_equal(frame, reader.read(legacy, None).collect().rename({"_id": "id"}))

    @pytest.mark.parametrize(
        ("declaration", "error", "message"),
        [
            pytest.param(
                FromTable(Incidence).where(col("car_license.plate") == "x"),
                InvalidUse,
                "nested field 'car_license.plate'",
                id="nested-filter",
            ),
            pytest.param(
                FromTable("orders")
                .with_schema((ColumnSchema("total", LoomDtype.INT64),))
                .where(col("state") == "open"),
                InvalidValue,
                "state not in the declared schema",
                id="undeclared-column",
            ),
        ],
    )
    def test_refuses_what_it_cannot_filter(
        self,
        read_table: TableReads,
        declaration: FromTable,
        error: type[Exception],
        message: str,
    ) -> None:
        with pytest.raises(error, match=message):
            read_table(declaration)


class TestAbsentFields:
    def test_a_field_no_document_holds_is_warned_once(
        self, read_table: TableReads, caplog: pytest.LogCaptureFixture
    ) -> None:
        caplog.set_level(logging.WARNING)

        read_table(FromTable(Incidence), [{"_id": "a", "year": 1}, {"_id": "b", "model_year": 2}])

        (warning,) = CapturedLog(caplog).named(ETLEvent.SOURCE_SCHEMA_DRIFTED)
        assert warning[ETLKey.COLUMNS] == ["car_license"]

    def test_a_read_holding_no_requested_field_fails(self, read_table: TableReads) -> None:
        with pytest.raises(InvalidValue, match="any of the fields car_license, year"):
            read_table(FromTable(Incidence), [{"_id": "a", "car_license": "x"}])

    @pytest.mark.parametrize(
        ("declaration", "documents"),
        [
            pytest.param(FromTable(Incidence), [], id="no-documents"),
            pytest.param(FromTable(Incidence).columns("id"), [{"_id": "a"}], id="only-the-id"),
            pytest.param(
                FromTable(Incidence).columns("year"), [{"year": None}], id="a-null-is-present"
            ),
        ],
    )
    def test_is_no_failure(
        self,
        read_table: TableReads,
        declaration: FromTable,
        documents: list[dict[str, Any]],
    ) -> None:
        assert read_table(declaration, documents).height == len(documents)

    @pytest.mark.parametrize(
        ("rows", "expected"),
        [
            pytest.param(1, ["a"], id="cut-short"),
            pytest.param(5, None, id="exhausted"),
        ],
    )
    def test_is_judged_unless_the_limit_cuts_the_read(
        self, table_client: FakeMongoClient, rows: int, expected: list[str] | None
    ) -> None:
        documents = [{"_id": "a"}, {"_id": "b"}]
        table_client.databases["app"] = _FakeDatabase({"incidences": documents})
        reader = MongoTableReader(MongoSourceReader(table_client, "app"), {})
        read = reader.read(FromTable(Incidence)._to_spec("rows"), None).head(rows)

        with pytest.raises(InvalidValue) if expected is None else nullcontext():
            assert read.collect()["id"].to_list() == expected


class TestPushedFilter:
    @pytest.mark.parametrize(
        ("declaration", "expected"),
        [
            pytest.param(
                FromTable(Incidence).where(col("car_license") == "x"),
                {
                    "$or": [
                        {"carLicense": {"$in": ["x"]}},
                        {"carLicense": {"$type": ["number", "bool"]}},
                    ]
                },
                id="stored-name",
            ),
            pytest.param(
                FromTable("orders").where(col("status") == {"$ne": None}),
                {"status": {"$in": [{"$ne": None}]}},
                id="a-mapping-is-data",
            ),
            pytest.param(
                FromTable(Incidence).where((col("car_license") == "x") | (col("year") == "2000")),
                {},
                id="half-an-or",
            ),
            pytest.param(
                FromTable(Incidence).where((col("car_license") == "x") & (col("year") == "2000")),
                {
                    "$or": [
                        {"carLicense": {"$in": ["x"]}},
                        {"carLicense": {"$type": ["number", "bool"]}},
                    ]
                },
                id="half-an-and",
            ),
            pytest.param(
                FromTable("orders")
                .with_schema((ColumnSchema("ratio", LoomDtype.FLOAT32),))
                .where(col("ratio") > 0.5),
                {},
                id="float32-rounds",
            ),
            pytest.param(
                FromTable("orders")
                .with_schema((ColumnSchema("ratio", LoomDtype.FLOAT64),))
                .where(col("ratio") > 0.5),
                {"$or": [{"ratio": {"$gt": 0.5}}, {"ratio": {"$type": ["string"]}}]},
                id="float64",
            ),
            pytest.param(FromTable(Visit).where(col("price") > 1), {}, id="decimal-column"),
        ],
    )
    def test_asks_mongo_only_what_it_compares_as_polars(
        self,
        pushed_filter: Callable[[FromTable], Any],
        declaration: FromTable,
        expected: dict[str, Any],
    ) -> None:
        assert pushed_filter(declaration) == expected
