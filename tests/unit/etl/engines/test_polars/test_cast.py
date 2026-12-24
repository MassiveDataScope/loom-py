"""Unit tests for casting between Polars dtypes, ISO 8601 text included."""

from __future__ import annotations

from datetime import UTC, date, datetime

import polars as pl
import pytest

from loom.etl.engines.polars._cast import cast_expr

_US = pl.Datetime("us")
_UTC = pl.Datetime("us", "UTC")
_DAY = date(2024, 1, 31)


def _cast(
    value: object, source: pl.DataType, target: pl.DataType, *, strict: bool = True
) -> object:
    frame = pl.DataFrame({"a": [value, None]}, schema={"a": source}).lazy()
    out = frame.select(cast_expr(pl.col("a"), source, target, strict=strict)).collect()["a"]
    assert out.dtype == target
    assert out[1] is None
    return out.to_list()[0]


class TestCastExpr:
    @pytest.mark.parametrize(
        ("text", "target", "expected"),
        [
            ("2024-01-31", pl.Date(), _DAY),
            ("2024-01-31T10:20", _US, datetime(2024, 1, 31, 10, 20)),
            ("2024-01-31T10:20:30", _US, datetime(2024, 1, 31, 10, 20, 30)),
            ("2024-01-31T10:20:30.123", _US, datetime(2024, 1, 31, 10, 20, 30, 123000)),
            ("2024-01-31T10:20:30+02:00", _US, datetime(2024, 1, 31, 10, 20, 30)),
            ("2024-01-31T10:20:30Z", _US, datetime(2024, 1, 31, 10, 20, 30)),
            ("2024-01-31T10:20:30+02", _US, datetime(2024, 1, 31, 10, 20, 30)),
            ("2024-01-31T10:20:30", pl.Datetime("ns"), datetime(2024, 1, 31, 10, 20, 30)),
            ("2024-01-31T10:20:30+02:00", _UTC, datetime(2024, 1, 31, 8, 20, 30, tzinfo=UTC)),
            ("2024-01-31T10:20Z", _UTC, datetime(2024, 1, 31, 10, 20, tzinfo=UTC)),
            ("2024-01-31T10:20:30 +02:00", _US, datetime(2024, 1, 31, 10, 20, 30)),
            ("2024-01-31T10:20:30 +02:00", _UTC, datetime(2024, 1, 31, 8, 20, 30, tzinfo=UTC)),
            ("2024-01-31T10:20:30  +02:00", _US, datetime(2024, 1, 31, 10, 20, 30)),
            ("2024-01-31T10:20:30  +02:00", _UTC, datetime(2024, 1, 31, 8, 20, 30, tzinfo=UTC)),
            ("2024-01-31T10:20:30  Z", _UTC, datetime(2024, 1, 31, 10, 20, 30, tzinfo=UTC)),
            ("2024-01-31T10:20  +02:00", _UTC, datetime(2024, 1, 31, 8, 20, tzinfo=UTC)),
            ("2024-01-31T10:20:30z", _US, datetime(2024, 1, 31, 10, 20, 30)),
            ("2024-01-31T10:20:30z", _UTC, datetime(2024, 1, 31, 10, 20, 30, tzinfo=UTC)),
        ],
    )
    def test_iso_text_is_read_as_a_date_or_datetime(
        self, text: str, target: pl.DataType, expected: object
    ) -> None:
        assert _cast(text, pl.String(), target) == expected

    @pytest.mark.parametrize(
        ("text", "target"),
        [
            ("01/02/2024", pl.Date()),
            ("2024-01-31T10:00:00", pl.Date()),
            ("2024-01-31", _US),
            ("2024-01-31T10:00:00", _UTC),
            ("2024-01-31T10:00:00+02:", _UTC),
            ("2024-01-31T10:00:00+02::00", _UTC),
            ("2024-01-31T10:00:00+02 00", _UTC),
            ("2024-01-31T10:00:00|+02::00", _UTC),
            ("2024-01-31T10:00:00|+02:00", _UTC),
            ("2024-01-31T10:00:00+02 +02:00", _UTC),
            ("2500-01-01T00:00:00", pl.Datetime("ns")),
            ("2262-04-11T23:47:16.854775808", pl.Datetime("ns")),
            ("2262-04-11T23:47:16.854775808Z", pl.Datetime("ns", "UTC")),
        ],
        ids=[
            "day first",
            "a datetime for a date",
            "a date for a datetime",
            "no offset",
            "half an offset",
            "an offset with two colons",
            "an offset with a space",
            "a bar and an offset with two colons",
            "a bar before the offset",
            "two offsets",
            "a year out of range",
            "a nanosecond out of range",
            "a nanosecond out of range with an offset",
        ],
    )
    def test_other_text_raises_or_becomes_null(self, text: str, target: pl.DataType) -> None:
        with pytest.raises(pl.exceptions.InvalidOperationError):
            _cast(text, pl.String(), target)

        assert _cast(text, pl.String(), target, strict=False) is None

    @pytest.mark.parametrize(
        ("text", "nanoseconds"),
        [
            ("2262-04-11T23:47:16.854775807", 2**63 - 1),
            ("1677-09-21T00:12:43.145224192", -(2**63)),
        ],
        ids=["last", "first"],
    )
    @pytest.mark.parametrize("strict", [True, False])
    def test_the_limits_of_nanoseconds_are_read_exactly(
        self, text: str, nanoseconds: int, strict: bool
    ) -> None:
        frame = pl.DataFrame({"a": [text]})
        cast = cast_expr(pl.col("a"), pl.String(), pl.Datetime("ns"), strict=strict)

        assert frame.select(cast.to_physical()).item() == nanoseconds

    @pytest.mark.parametrize(
        ("value", "source", "target", "expected"),
        [
            (["2024-01-31"], pl.List(pl.String), pl.List(pl.Date), [_DAY]),
            (["2024-01-31"], pl.Array(pl.String, 1), pl.Array(pl.Date, 1), [_DAY]),
            (
                {"day": "2024-01-31", "extra": 1},
                pl.Struct({"day": pl.String, "extra": pl.Int64}),
                pl.Struct({"day": pl.Date, "absent": pl.Int64}),
                {"day": _DAY, "absent": None},
            ),
            (
                [{"day": "2024-01-31"}],
                pl.List(pl.Struct({"day": pl.String})),
                pl.List(pl.Struct({"day": pl.Date})),
                [{"day": _DAY}],
            ),
        ],
        ids=["list", "array", "struct", "list of structs"],
    )
    def test_nested_text_is_read_too(
        self, value: object, source: pl.DataType, target: pl.DataType, expected: object
    ) -> None:
        result = _cast(value, source, target)

        assert (result.to_list() if isinstance(result, pl.Series) else result) == expected

    @pytest.mark.parametrize(
        ("target", "expected"),
        [
            (pl.Struct({"y": pl.String, "x": pl.Int64}), {"y": "b", "x": 1}),
            (pl.Struct({"x": pl.Float64, "z": pl.Int64}), {"x": 1.0, "z": None}),
            (pl.Struct({"z": pl.Int64}), {"z": None}),
        ],
        ids=["other order", "one missing and one extra", "none in common"],
    )
    def test_struct_fields_are_matched_by_name(
        self, target: pl.DataType, expected: dict[str, object]
    ) -> None:
        source = pl.Struct({"x": pl.Int64, "y": pl.String})

        assert _cast({"x": 1, "y": "b"}, source, target) == expected
        assert _cast([{"x": 1, "y": "b"}], pl.List(source), pl.List(target)) == [expected]

    def test_a_struct_value_that_does_not_fit_raises(self) -> None:
        source, target = pl.Struct({"x": pl.String}), pl.Struct({"x": pl.Int64, "z": pl.Int64})

        with pytest.raises(pl.exceptions.InvalidOperationError):
            _cast({"x": "bad"}, source, target)

    def test_a_nested_cast_keeps_the_column_name(self) -> None:
        source, target = pl.Struct({"day": pl.String}), pl.Struct({"day": pl.Date})
        frame = pl.DataFrame({"stay": [{"day": "2024-01-31"}]})

        assert frame.select(cast_expr(pl.col("stay"), source, target)).columns == ["stay"]

    def test_other_types_use_the_polars_cast(self) -> None:
        assert _cast("1.5", pl.String(), pl.Float64()) == 1.5
