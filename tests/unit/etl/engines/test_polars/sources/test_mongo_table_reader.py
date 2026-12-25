"""``FromTable`` over a routed MongoDB collection: names, filters and absent fields."""

from __future__ import annotations

import logging
from collections.abc import Callable
from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any

import pytest
from bson import ObjectId
from polars.testing import assert_frame_equal

from loom.core.errors import InvalidUse, InvalidValue
from loom.core.expr.nodes import ExprNode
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
from loom.testing import make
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
    def test_a_read_names_the_columns_as_the_model(self, read_table: TableReads) -> None:
        documents = [
            {"_id": ObjectId(_HEX), "carLicense": "x", "year": None, "model_year": 2019},
            {"_id": "b", "carLicense": None, "year": 2020, "model_year": 1999},
        ]

        frame = read_table(FromTable(Incidence), documents)

        assert frame.to_dicts() == [
            {"id": _HEX, "car_license": "x", "year": 2019},
            {"id": "b", "car_license": None, "year": 2020},
        ]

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

    def test_a_table_without_model_keeps_the_stored_names(self, read_table: TableReads) -> None:
        frame = read_table(FromTable("incidences"), [{"_id": "a", "carLicense": "x"}])

        assert frame.to_dicts() == [{"_id": "a", "carLicense": "x"}]

    def test_a_schema_names_the_fields_as_stored(self, read_table: TableReads) -> None:
        schema = (make(ColumnSchema, name="total", dtype=LoomDtype.INT64),)

        frame = read_table(FromTable("orders").with_schema(schema), [{"total": 3}])

        assert frame.to_dicts() == [{"total": 3}]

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

    def test_a_read_cut_short_is_not_judged(self, table_client: FakeMongoClient) -> None:
        documents = [{"_id": "a"}, {"_id": "b", "year": 1}]
        table_client.databases["app"] = _FakeDatabase({"incidences": documents})
        reader = MongoTableReader(MongoSourceReader(table_client, "app"), {})

        frame = reader.read(FromTable(Incidence)._to_spec("rows"), None).head(1).collect()

        assert frame.height == 1


class TestPushedFilter:
    @pytest.mark.parametrize(
        ("predicate", "expected"),
        [
            pytest.param(col("car_license") == "x", {"carLicense": "x"}, id="one-name"),
            pytest.param(col("car_license") != "x", {"carLicense": {"$ne": "x"}}, id="ne"),
            pytest.param(
                col("year") > 2000,
                {
                    "$or": [
                        {"$and": [{"year": {"$ne": None}}, {"year": {"$gt": 2000}}]},
                        {"$and": [{"year": None}, {"model_year": {"$gt": 2000}}]},
                    ]
                },
                id="several-names",
            ),
            pytest.param(
                col("id") == _HEX, {"_id": {"$in": [_HEX, ObjectId(_HEX)]}}, id="object-id"
            ),
            pytest.param(
                col("id") != _HEX, {"_id": {"$nin": [_HEX, ObjectId(_HEX)]}}, id="object-id-ne"
            ),
            pytest.param(
                col("id") > _HEX,
                {"$or": [{"_id": {"$gt": _HEX}}, {"_id": {"$gt": ObjectId(_HEX)}}]},
                id="object-id-range",
            ),
            pytest.param(col("id") == _HEX.upper(), {"_id": _HEX.upper()}, id="upper-case-hex"),
            pytest.param(col("year") == "2000", {}, id="operand-of-another-type"),
            pytest.param(
                (col("car_license") == "x") | (col("year") == "2000"), {}, id="half-pushable"
            ),
            pytest.param(~(col("year") == "2000"), {}, id="not-unpushable"),
        ],
    )
    def test_names_the_stored_fields(
        self,
        pushed_filter: Callable[[FromTable], Any],
        predicate: ExprNode,
        expected: dict[str, Any],
    ) -> None:
        assert pushed_filter(FromTable(Incidence).where(predicate)) == expected

    @pytest.mark.parametrize(
        ("predicate", "expected"),
        [
            pytest.param(
                col("day") == date(2024, 1, 2),
                {"day": {"$in": ["2024-01-02", datetime(2024, 1, 2, tzinfo=UTC)]}},
                id="date-both-storages",
            ),
            pytest.param(
                col("seen") >= datetime(2024, 1, 1, 0, 0, 0, 500),
                {"seen": {"$gt": datetime(2024, 1, 1)}},
                id="sub-millisecond-floored",
            ),
            pytest.param(
                col("seen") == datetime(2024, 1, 1, 0, 0, 0, 500),
                {"seen": {"$in": []}},
                id="sub-millisecond-never-equal",
            ),
            pytest.param(col("price") > 1, {}, id="decimal-column"),
        ],
    )
    def test_keeps_wrapped_values_for_polars(
        self,
        pushed_filter: Callable[[FromTable], Any],
        predicate: ExprNode,
        expected: dict[str, Any],
    ) -> None:
        pushed = pushed_filter(FromTable(Visit).where(predicate))

        assert (pushed.get("$or") or [{}])[0] == expected

    def test_a_document_holding_a_wrapper_is_always_returned(
        self, pushed_filter: Callable[[FromTable], Any]
    ) -> None:
        pushed = pushed_filter(FromTable(Visit).where(col("note") == "x"))

        assert pushed == {"$or": [{"note": "x"}, {"note": {"$type": "object"}}]}

    def test_polars_filters_what_mongo_returns(self, read_table: TableReads) -> None:
        documents = [{"year": 1}, {"year": None}, {"year": 2}]

        frame = read_table(FromTable(Incidence).where(col("year") != 1).columns("id"), documents)

        assert frame.height == 1
