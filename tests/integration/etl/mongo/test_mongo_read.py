"""``FromTable`` on a table routed to MongoDB gives what the Delta table gives."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pytest
from polars.testing import assert_frame_equal

from loom.core.expr.nodes import ExprNode
from loom.core.model.redaction import Dsn
from loom.etl.declarative.expr._refs import col
from loom.etl.declarative.source import FromTable
from loom.etl.engines.polars._table_reader import PolarsTableReader
from loom.etl.storage import StorageLocator, TablePathConfig

from .conftest import IDS, Reads, Visit

pytestmark = pytest.mark.integration

_SUB_MS = datetime(2024, 1, 1, 8, 0, 0, 500)
_PLUS_TWO = timezone(timedelta(hours=2))


class TestMongoParity:
    @pytest.mark.parametrize(
        "predicate",
        [
            pytest.param(col("car_name") != "beta", id="ne"),
            pytest.param(~(col("car_name") == "beta"), id="not"),
            pytest.param(col("car_name") > "Z", id="text-order"),
            pytest.param(col("car_name") == None, id="eq-null"),  # noqa: E711
            pytest.param(col("amount").isin([1, 3]), id="in"),
            pytest.param(~col("amount").isin([1, None]), id="not-in-null"),
            pytest.param((col("amount") > 1) | (col("car_name") == "beta"), id="or"),
            pytest.param(~((col("amount") > 1) & (col("paid") == True)), id="not-and"),  # noqa: E712
            pytest.param(col("price") > Decimal("2"), id="decimal"),
            pytest.param(~(col("price") > 2), id="decimal-int"),
            pytest.param(col("day") == date(2024, 1, 1), id="date-eq"),
            pytest.param(col("day") != date(2024, 3, 1), id="date-ne"),
            pytest.param(~(col("day") < date(2024, 2, 1)), id="date-not-lt"),
            pytest.param(col("day").isin([date(2024, 1, 1), date(2024, 2, 1)]), id="date-in"),
            pytest.param(col("seen") >= datetime(2024, 3, 1), id="naive-extended-json"),
            pytest.param(~(col("seen") >= datetime(2024, 3, 1)), id="not-extended-json"),
            pytest.param(col("seen") >= _SUB_MS, id="sub-ms-ge"),
            pytest.param(col("seen") < _SUB_MS, id="sub-ms-lt"),
            pytest.param(~(col("seen") == _SUB_MS), id="sub-ms-not-eq"),
            pytest.param(col("sent") == datetime(2024, 1, 1, 8, tzinfo=UTC), id="aware"),
            pytest.param(col("sent") > datetime(2024, 1, 1, 9, tzinfo=_PLUS_TWO), id="zone"),
            pytest.param(col("year") != 2021, id="names-ne"),
            pytest.param(~(col("year") >= 2021), id="names-not-ge"),
            pytest.param(col("year").isin([2019, 1999]), id="names-in"),
            pytest.param(col("car_name") == "28001", id="text-stored-as-number"),
            pytest.param(~(col("car_name") != "28001"), id="not-ne-stored-as-number"),
            pytest.param(col("paid") == False, id="bool-stored-as-number"),  # noqa: E712
            pytest.param(col("id") == IDS[1], id="object-id"),
            pytest.param(col("id") != IDS[1], id="object-id-ne"),
            pytest.param(col("id").isin([IDS[0], IDS[3]]), id="object-id-in"),
            pytest.param(~(col("id") < IDS[2]), id="object-id-order"),
            pytest.param(col("id") != IDS[1].upper(), id="upper-case-hex"),
        ],
    )
    def test_a_predicate_matches_the_rows_it_matches_on_delta(
        self, lake: Path, read: Reads, predicate: ExprNode
    ) -> None:
        declaration = FromTable(Visit).where(predicate)
        delta = PolarsTableReader(StorageLocator(TablePathConfig(uri=Dsn(str(lake))).to_location()))

        from_delta = delta.read(declaration._to_spec("rows"), object()).collect()

        assert_frame_equal(
            read(declaration), from_delta, check_row_order=False, check_column_order=False
        )

    @pytest.mark.parametrize(
        "predicate",
        [
            pytest.param(col("status") != "closed", id="ne"),
            pytest.param(~(col("status") == "closed"), id="not-eq"),
            pytest.param(~col("status").isin(["closed", None]), id="not-in"),
            pytest.param(col("status") != None, id="ne-null"),  # noqa: E711
            pytest.param(~((col("status") == "closed") | (col("total") > 1)), id="not-or"),
            pytest.param(~((col("status") == "open") & (col("total") > 1)), id="not-and"),
            pytest.param(~~(col("status") != "closed"), id="not-not"),
        ],
    )
    def test_a_predicate_without_schema_matches_the_rows_it_matches_on_delta(
        self, lake: Path, read: Reads, predicate: ExprNode
    ) -> None:
        declaration = FromTable("orders").where(predicate).columns("ref")
        delta = PolarsTableReader(StorageLocator(TablePathConfig(uri=Dsn(str(lake))).to_location()))

        from_delta = delta.read(declaration._to_spec("rows"), object()).collect()

        assert_frame_equal(read(declaration), from_delta, check_row_order=False)

    def test_a_column_read_only_for_the_filter_does_not_reach_the_step(self, read: Reads) -> None:
        frame = read(FromTable(Visit).where(col("year") == 2021).columns("car_name"))

        assert frame.to_dicts() == [{"car_name": "Alpha"}]
