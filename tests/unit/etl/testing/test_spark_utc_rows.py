"""Tests for reading collected Spark rows with every ``TimestampType`` value as a UTC instant."""

from __future__ import annotations

import time
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import Row  # noqa: E402
from pyspark.sql.types import (  # noqa: E402
    ArrayType,
    DataType,
    LongType,
    MapType,
    StringType,
    StructField,
    StructType,
    TimestampNTZType,
    TimestampType,
)

from loom.etl.testing.spark import _UtcInstants  # noqa: E402

_NOON_IN_PROCESS_ZONE = datetime(2026, 11, 28, 12)
_TEN_UTC = datetime(2026, 11, 28, 10, tzinfo=UTC)


@dataclass(frozen=True)
class _Frame:
    """A collected Spark frame: its schema and its rows."""

    schema: StructType
    rows: list[Row]

    def collect(self) -> list[Row]:
        return self.rows


def _one_value(spark_type: DataType, value: Any) -> _Frame:
    return _Frame(StructType([StructField("value", spark_type)]), [Row(value=value)])


@pytest.fixture(autouse=True)
def process_zone_two_hours_east(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    with monkeypatch.context() as patch:
        patch.setenv("TZ", "Etc/GMT-2")
        time.tzset()
        yield
    time.tzset()


class TestUtcRows:
    @pytest.mark.parametrize(
        ("frame", "expected"),
        [
            pytest.param(
                _Frame(
                    StructType([StructField("id", LongType()), StructField("amount", LongType())]),
                    [Row(id=1, amount=10)],
                ),
                {"id": 1, "amount": 10},
                id="flat",
            ),
            pytest.param(
                _one_value(StructType([StructField("name", StringType())]), Row(name="Ada")),
                {"value": {"name": "Ada"}},
                id="struct-without-timestamp-as-dict",
            ),
            pytest.param(
                _one_value(TimestampType(), _NOON_IN_PROCESS_ZONE),
                {"value": _TEN_UTC},
                id="timestamp",
            ),
            pytest.param(
                _one_value(
                    StructType([StructField("at", TimestampType())]),
                    Row(at=_NOON_IN_PROCESS_ZONE),
                ),
                {"value": {"at": _TEN_UTC}},
                id="inside-a-struct",
            ),
            pytest.param(
                _one_value(ArrayType(TimestampType()), [_NOON_IN_PROCESS_ZONE]),
                {"value": [_TEN_UTC]},
                id="inside-an-array",
            ),
            pytest.param(
                _one_value(
                    MapType(StringType(), TimestampType()), {"first": _NOON_IN_PROCESS_ZONE}
                ),
                {"value": {"first": _TEN_UTC}},
                id="inside-a-map",
            ),
            pytest.param(_one_value(TimestampType(), None), {"value": None}, id="null"),
            pytest.param(
                _one_value(TimestampNTZType(), _NOON_IN_PROCESS_ZONE),
                {"value": _NOON_IN_PROCESS_ZONE},
                id="wall-clock-stays-naive",
            ),
        ],
    )
    def test_rows_come_out_as_dicts_with_timestamps_in_utc(
        self, frame: _Frame, expected: dict[str, Any]
    ) -> None:
        assert _UtcInstants.rows_of(frame) == [expected]

    def test_a_timestamp_carries_the_utc_zone(self) -> None:
        (row,) = _UtcInstants.rows_of(_one_value(TimestampType(), _NOON_IN_PROCESS_ZONE))

        assert row["value"].tzinfo is UTC
