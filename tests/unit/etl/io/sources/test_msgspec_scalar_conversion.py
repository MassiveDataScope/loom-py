"""Characterize the scalar conversions used by document sources."""

from datetime import UTC, date, datetime, time, timedelta, timezone
from math import isnan
from typing import Annotated, Any

import msgspec
import polars as pl
import pytest

from loom.etl.io.sources._mongo_batch import MongoBatchProcessor

_INT64 = Annotated[int, msgspec.Meta(ge=-(2**63), le=2**63 - 1)]
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_NOON = datetime(2026, 1, 2, 12, tzinfo=UTC)
_DATE = date(2026, 1, 2)
_OFFSET = timezone(timedelta(hours=2))
_NAN = float("nan")
_INF = float("inf")


class TestMsgspecScalarConversion:
    @pytest.mark.parametrize(
        ("value", "expected"),
        [
            pytest.param(5, (5, 5.0, None, None, _EPOCH + timedelta(seconds=5), None), id="int"),
            pytest.param(
                "5", (5, 5.0, None, None, _EPOCH + timedelta(seconds=5), None), id="int-text"
            ),
            pytest.param(
                "5.0",
                (5, 5.0, None, None, _EPOCH + timedelta(seconds=5), None),
                id="integral-float-text",
            ),
            pytest.param(
                "1e3",
                (1000, 1000.0, None, None, _EPOCH + timedelta(seconds=1000), None),
                id="exponent",
            ),
            pytest.param(
                5.0, (5, 5.0, None, None, _EPOCH + timedelta(seconds=5), None), id="integral-float"
            ),
            pytest.param(
                5.5, (None, 5.5, None, None, _EPOCH + timedelta(seconds=5.5), None), id="fraction"
            ),
            pytest.param(
                "5.5",
                (None, 5.5, None, None, _EPOCH + timedelta(seconds=5.5), None),
                id="fraction-text",
            ),
            pytest.param(" 5 ", (None,) * 6, id="padded"),
            pytest.param("", (None,) * 6, id="empty"),
            pytest.param("abc", (None,) * 6, id="garbage"),
            pytest.param(True, (None, None, True, None, None, None), id="true"),
            pytest.param(False, (None, None, False, None, None, None), id="false"),
            pytest.param(1, (1, 1.0, True, None, _EPOCH + timedelta(seconds=1), None), id="one"),
            pytest.param(0, (0, 0.0, False, None, _EPOCH, None), id="zero"),
            pytest.param(
                "1", (1, 1.0, True, None, _EPOCH + timedelta(seconds=1), None), id="one-text"
            ),
            pytest.param("0", (0, 0.0, False, None, _EPOCH, None), id="zero-text"),
            pytest.param("true", (None, None, True, None, None, None), id="true-text"),
            pytest.param("false", (None, None, False, None, None, None), id="false-text"),
            pytest.param("True", (None, None, True, None, None, None), id="title-case-true"),
            pytest.param("yes", (None,) * 6, id="boolean-alias"),
            pytest.param(
                2, (2, 2.0, None, None, _EPOCH + timedelta(seconds=2), None), id="non-binary-int"
            ),
            pytest.param(
                1.0, (1, 1.0, None, None, _EPOCH + timedelta(seconds=1), None), id="binary-float"
            ),
            pytest.param(_NAN, (None, _NAN, None, None, None, None), id="nan"),
            pytest.param(_INF, (None, _INF, None, None, None, None), id="infinity"),
            pytest.param(
                2**70, (None, 1.1805916207174113e21, None, None, None, None), id="overflow"
            ),
            pytest.param(_NOON, (None, None, None, None, _NOON, None), id="datetime"),
            pytest.param(_DATE, (None, None, None, _DATE, None, None), id="date"),
            pytest.param("2026-01-02", (None, None, None, _DATE, None, None), id="iso-date"),
            pytest.param(
                "2026-01-02T12:00:00Z", (None, None, None, None, _NOON, None), id="iso-zoned"
            ),
            pytest.param(
                "2026-01-02T12:00:00",
                (None, None, None, None, datetime(2026, 1, 2, 12), None),
                id="iso-naive",
            ),
            pytest.param(
                "2026-01-02 12:00:00",
                (None, None, None, None, datetime(2026, 1, 2, 12), None),
                id="space-delimiter",
            ),
            pytest.param(
                "2026-01-02T14:00:00+02:00",
                (None, None, None, None, datetime(2026, 1, 2, 14, tzinfo=_OFFSET), None),
                id="offset",
            ),
            pytest.param(
                1767355200, (1767355200, 1767355200.0, None, None, _NOON, None), id="epoch-seconds"
            ),
            pytest.param(
                1767355200000,
                (1767355200000, 1767355200000.0, None, None, None, None),
                id="epoch-millis",
            ),
            pytest.param({"x": 1}, (None,) * 6, id="object"),
            pytest.param([1], (None,) * 6, id="list"),
            pytest.param(b"x", (None,) * 6, id="bytes"),
            pytest.param(time(12), (None, None, None, None, None, time(12)), id="time"),
            pytest.param("12:00:00", (None, None, None, None, None, time(12)), id="time-text"),
            pytest.param(
                "12:00:00Z", (None, None, None, None, None, time(12, tzinfo=UTC)), id="time-zulu"
            ),
            pytest.param(
                "12:00:00+02:00",
                (None, None, None, None, None, time(12, tzinfo=_OFFSET)),
                id="time-offset",
            ),
            pytest.param("12:00", (None,) * 6, id="time-no-seconds"),
            pytest.param(" 12:00:00 ", (None,) * 6, id="time-padded"),
        ],
    )
    def test_lax_conversion_table(self, value: object, expected: tuple[Any, ...]) -> None:
        schema = {
            "integer": pl.Int64(),
            "number": pl.Float64(),
            "boolean": pl.Boolean(),
            "date": pl.Date(),
            "datetime": pl.Datetime("us", "UTC"),
            "time": pl.Time(),
        }
        processor = MongoBatchProcessor(schema_str_fields=frozenset())

        library_results = tuple(
            self._converted(value, target) for target in (_INT64, float, bool, date, datetime, time)
        )
        processor.build_frame([dict.fromkeys(schema, value)], schema)

        assert (library_results, processor.refused_values) == (expected, expected.count(None))

    def _converted(self, value: object, target: Any) -> Any:
        try:
            result = msgspec.convert(value, target, strict=False)
        except msgspec.ValidationError:
            return None
        return _NAN if isinstance(result, float) and isnan(result) else result

    def test_narrow_integer_bounds_reject_overflow(self) -> None:
        target = Annotated[int, msgspec.Meta(ge=-128, le=127)]

        with pytest.raises(msgspec.ValidationError, match="Expected `int` <= 127"):
            msgspec.convert(300, target, strict=False)

    def test_unsigned_64_upper_constraint_exceeds_msgspec_metadata_range(self) -> None:
        target = Annotated[int, msgspec.Meta(ge=0, le=2**64 - 1)]

        with pytest.raises(ValueError, match="don't fit in an int64"):
            msgspec.convert(2**64 - 1, target, strict=False)
