from __future__ import annotations

import datetime as dt

import pytest

from loom.core.errors import InvalidType, InvalidValue
from loom.core.model import BaseModel, ColumnField, RowScoped, ScopedField
from loom.core.model.introspection import declared_partition
from loom.core.model.partition import PartitionRange, RangePartition
from loom.core.model.types import DateTime, Integer, String, Text
from loom.testing import make


class TestPartitionRangeNaming:
    @pytest.mark.parametrize(
        ("period", "expected"),
        [("day", "events_p20260228"), ("month", "events_p202602"), ("year", "events_p2026")],
        ids=["day", "month", "year"],
    )
    def test_name_for_uses_the_enum_period_suffix(self, period: str, expected: str) -> None:
        from loom.core.model.partition import PartitionInterval

        name = PartitionRange.name_for("events", dt.date(2026, 2, 28), PartitionInterval(period))

        assert name == expected

    def test_name_for_rejects_an_unparsed_interval(self) -> None:
        with pytest.raises(AttributeError, match="suffix"):
            PartitionRange.name_for("events", dt.date(2026, 2, 28), "day")  # type: ignore[arg-type]


class AcmePartitionEvent(BaseModel, RowScoped):
    __tablename__ = "events"
    __partition_by__ = ("RANGE", "at")
    owner_id: str = ScopedField(String(36), primary_key=True, scope="owner")
    at: dt.datetime = ColumnField(DateTime(), primary_key=True)
    kind: str = ColumnField(Text)


class AcmePartitionPlain(BaseModel, RowScoped):
    __tablename__ = "plain"
    owner_id: str = ScopedField(String(36), primary_key=True, scope="owner")
    id: int = ColumnField(Integer, primary_key=True)


def _model(partition_by: object, **extra: object) -> type:
    namespace: dict[str, object] = {
        "__tablename__": "events_bad",
        "__partition_by__": partition_by,
        "__annotations__": {"owner_id": str, "at": dt.datetime, "code": str, "n": int},
        "owner_id": ScopedField(String(36), primary_key=True, scope="owner"),
        "at": ColumnField(DateTime(), primary_key=True),
        "code": ColumnField(Text),
        "n": ColumnField(Integer),
        **extra,
    }
    return type("Bad", (BaseModel, RowScoped), namespace)


class TestPartitionDeclaration:
    def test_a_range_partition_names_its_column(self) -> None:
        assert declared_partition(AcmePartitionEvent) == make(RangePartition, column="at")

    def test_a_model_without_partition_by_is_not_partitioned(self) -> None:
        assert declared_partition(AcmePartitionPlain) is None

    @pytest.mark.parametrize(
        "strategy", ["LIST", "HASH", "list"], ids=["list", "hash", "lowercase"]
    )
    def test_list_and_hash_are_refused_by_name(self, strategy: str) -> None:
        model = _model((strategy, "at"))
        with pytest.raises(
            InvalidValue, match=rf"Bad: __partition_by__ strategy {strategy!r}.*RANGE"
        ):
            declared_partition(model)

    @pytest.mark.parametrize(
        ("value", "error"),
        [
            ("RANGE", InvalidType),
            (("RANGE",), InvalidValue),
            (("RANGE", "at", "x"), InvalidValue),
            (("RANGE", 3), InvalidType),
        ],
        ids=["string", "missing-column", "extra-item", "non-string-column"],
    )
    def test_a_malformed_declaration_is_refused(
        self, value: object, error: type[Exception]
    ) -> None:
        model = _model(value)
        with pytest.raises(error, match=r"Bad: __partition_by__"):
            declared_partition(model)

    def test_an_unknown_column_is_refused(self) -> None:
        model = _model(("RANGE", "when"))
        with pytest.raises(ValueError, match="names unknown column 'when'"):
            declared_partition(model)

    def test_a_column_outside_the_primary_key_is_refused(self) -> None:
        model = _model(("RANGE", "at"), at=ColumnField(DateTime()))

        with pytest.raises(ValueError, match="'at' must be part of the primary key"):
            declared_partition(model)

    def test_a_column_that_is_not_a_timestamp_is_refused(self) -> None:
        model = _model(("RANGE", "n"), n=ColumnField(Integer, primary_key=True))

        with pytest.raises(ValueError, match="'n' must be a DateTime column"):
            declared_partition(model)

    def test_a_unique_key_without_the_partition_column_is_refused(self) -> None:
        model = _model(("RANGE", "at"), __unique__=(("owner_id", "code"),))

        with pytest.raises(ValueError, match=r"unique key \(owner_id, code\) lacks .* 'at'"):
            declared_partition(model)

    def test_a_partial_unique_without_the_partition_column_is_refused(self) -> None:
        model = _model(
            ("RANGE", "at"), __partial_unique__={"live": (("owner_id", "code"), "n > 0")}
        )

        with pytest.raises(ValueError, match=r"unique key \(owner_id, code\) lacks .* 'at'"):
            declared_partition(model)

    def test_an_unscoped_model_cannot_be_partitioned(self) -> None:
        class Loose(BaseModel):
            __tablename__ = "loose"
            __partition_by__ = ("RANGE", "at")
            id: int = ColumnField(Integer, primary_key=True)
            at: dt.datetime = ColumnField(DateTime(), primary_key=True)

        with pytest.raises(
            ValueError, match="Loose: __partition_by__ is only for row-scoped models"
        ):
            declared_partition(Loose)

    def test_monthly_partitions_cover_the_range_from_the_month_of_start(self) -> None:
        partitions = PartitionRange.from_date_range(
            "events", dt.date(2026, 11, 15), dt.date(2027, 2, 1)
        )

        assert partitions == tuple(
            make(PartitionRange, name=name, lower=lower, upper=upper)
            for name, lower, upper in (
                ("events_p202611", "2026-11-01 00:00:00+00", "2026-12-01 00:00:00+00"),
                ("events_p202612", "2026-12-01 00:00:00+00", "2027-01-01 00:00:00+00"),
                ("events_p202701", "2027-01-01 00:00:00+00", "2027-02-01 00:00:00+00"),
            )
        )

    def test_daily_partitions_cross_the_month_boundary(self) -> None:
        daily = PartitionRange.from_date_range(
            "events", dt.date(2026, 2, 28), dt.date(2026, 3, 2), "day"
        )

        assert [p.name for p in daily] == ["events_p20260228", "events_p20260301"]

    def test_yearly_partitions_cover_whole_calendar_years(self) -> None:
        yearly = PartitionRange.from_date_range(
            "events", dt.date(2026, 6, 1), dt.date(2027, 6, 1), "year"
        )

        assert [(p.name, p.lower, p.upper) for p in yearly] == [
            ("events_p2026", "2026-01-01 00:00:00+00", "2027-01-01 00:00:00+00"),
            ("events_p2027", "2027-01-01 00:00:00+00", "2028-01-01 00:00:00+00"),
        ]

    def test_a_datetime_bound_is_read_as_its_date(self) -> None:
        start = dt.datetime(2026, 1, 31, 23, 0, tzinfo=dt.UTC)

        (partition,) = PartitionRange.from_date_range("events", start, dt.date(2026, 2, 1))

        assert partition.name == "events_p202601"

    @pytest.mark.parametrize("end_month", [3, 1], ids=["empty", "reversed"])
    def test_an_empty_or_reversed_range_yields_nothing(self, end_month: int) -> None:
        start, end = dt.date(2026, 3, 1), dt.date(2026, end_month, 1)
        assert PartitionRange.from_date_range("events", start, end) == ()

    def test_an_unknown_interval_is_refused(self) -> None:
        start, end = dt.date(2026, 1, 1), dt.date(2026, 2, 1)
        with pytest.raises(ValueError, match="interval is not one of"):
            PartitionRange.from_date_range("events", start, end, "week")

    def test_a_partition_name_over_63_bytes_is_refused(self) -> None:
        table = "t" * 56

        start, end = dt.date(2026, 1, 1), dt.date(2026, 1, 2)
        with pytest.raises(ValueError, match="longer than the 63 bytes"):
            PartitionRange.from_date_range(table, start, end, "day")
