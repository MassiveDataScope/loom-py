from __future__ import annotations

import datetime as dt

import pytest

from loom.core.errors import InvalidType, InvalidValue
from loom.core.model import BaseModel, ColumnField, RowScoped, ScopedField
from loom.core.model.introspection import ModelConstraints
from loom.core.model.partition import PartitionInterval, PartitionRange, RangePartition
from loom.core.model.types import DateTime, Integer, String, Text
from loom.testing import make
from tests.unit.core.model.conftest import ModelFactory


class TestPartitionRangeNaming:
    def test_name_for_accepts_the_last_day(self) -> None:
        name = PartitionRange.name_for("events", dt.date.max, PartitionInterval.DAY)
        assert name == "events_p99991231"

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


class TestLakePartitionColumns:
    @pytest.mark.parametrize(
        ("attributes", "columns"),
        [
            pytest.param({"__partition_by__": ("year", "month")}, ("year", "month"), id="columns"),
            pytest.param({}, (), id="undeclared"),
            pytest.param({"__partition_by__": ("RANGE", "at")}, (), id="range"),
        ],
    )
    def test_the_column_form_names_the_lake_partitions(
        self,
        model_factory: ModelFactory,
        attributes: dict[str, object],
        columns: tuple[str, ...],
    ) -> None:
        constraints = make(ModelConstraints, model=model_factory(**attributes))

        assert constraints.partition_columns() == columns

    @pytest.mark.parametrize(
        ("value", "error", "problem"),
        [
            pytest.param("year", InvalidType, "must be a tuple", id="string"),
            pytest.param((), InvalidValue, "at least one column", id="empty"),
            pytest.param(("year", 3), InvalidType, "must be strings", id="non-string"),
            pytest.param(("year", "year"), InvalidValue, "repeats a column", id="repeated"),
        ],
    )
    def test_a_malformed_column_form_is_refused_naming_the_model(
        self, model_factory: ModelFactory, value: object, error: type[Exception], problem: str
    ) -> None:
        constraints = make(ModelConstraints, model=model_factory(__partition_by__=value))

        with pytest.raises(error, match=rf"AcmeDraft: __partition_by__ .*{problem}"):
            constraints.partition_columns()

    def test_postgres_refuses_a_lake_partition_on_an_unscoped_model(
        self, model_factory: ModelFactory
    ) -> None:
        constraints = make(ModelConstraints, model=model_factory(__partition_by__=("year",)))

        with pytest.raises(InvalidValue, match="partitions a lake table; Postgres takes"):
            constraints.partition()


class TestPartitionDeclaration:
    def test_a_range_partition_names_its_column(self) -> None:
        assert make(ModelConstraints, model=AcmePartitionEvent).partition() == make(
            RangePartition, column="at"
        )

    def test_a_model_without_partition_by_is_not_partitioned(self) -> None:
        assert make(ModelConstraints, model=AcmePartitionPlain).partition() is None

    @pytest.mark.parametrize(
        "strategy", ["LIST", "HASH", "list"], ids=["list", "hash", "lowercase"]
    )
    def test_list_and_hash_are_refused_by_name(self, strategy: str) -> None:
        model = _model((strategy, "at"))
        constraints = make(ModelConstraints, model=model)
        with pytest.raises(
            InvalidValue, match=rf"Bad: __partition_by__ strategy {strategy!r}.*RANGE"
        ):
            constraints.partition()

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
        constraints = make(ModelConstraints, model=model)
        with pytest.raises(error, match=r"Bad: __partition_by__"):
            constraints.partition()

    def test_an_unknown_column_is_refused(self) -> None:
        model = _model(("RANGE", "when"))
        constraints = make(ModelConstraints, model=model)
        with pytest.raises(ValueError, match="names unknown column 'when'"):
            constraints.partition()

    def test_a_column_outside_the_primary_key_is_refused(self) -> None:
        model = _model(("RANGE", "at"), at=ColumnField(DateTime()))

        constraints = make(ModelConstraints, model=model)
        with pytest.raises(ValueError, match="'at' must be part of the primary key"):
            constraints.partition()

    def test_a_column_that_is_not_a_timestamp_is_refused(self) -> None:
        model = _model(("RANGE", "n"), n=ColumnField(Integer, primary_key=True))

        constraints = make(ModelConstraints, model=model)
        with pytest.raises(ValueError, match="'n' must be a DateTime column"):
            constraints.partition()

    def test_a_unique_key_without_the_partition_column_is_refused(self) -> None:
        model = _model(("RANGE", "at"), __unique__=(("owner_id", "code"),))

        constraints = make(ModelConstraints, model=model)
        with pytest.raises(ValueError, match=r"unique key \(owner_id, code\) lacks .* 'at'"):
            constraints.partition()

    def test_a_partial_unique_without_the_partition_column_is_refused(self) -> None:
        model = _model(
            ("RANGE", "at"), __partial_unique__={"live": (("owner_id", "code"), "n > 0")}
        )

        constraints = make(ModelConstraints, model=model)
        with pytest.raises(ValueError, match=r"unique key \(owner_id, code\) lacks .* 'at'"):
            constraints.partition()

    def test_an_unscoped_model_cannot_be_partitioned(self) -> None:
        class Loose(BaseModel):
            __tablename__ = "loose"
            __partition_by__ = ("RANGE", "at")
            id: int = ColumnField(Integer, primary_key=True)
            at: dt.datetime = ColumnField(DateTime(), primary_key=True)

        constraints = make(ModelConstraints, model=Loose)
        with pytest.raises(
            ValueError, match="Loose: __partition_by__ is only for row-scoped models"
        ):
            constraints.partition()

    def test_monthly_partitions_cover_the_range_from_the_month_of_start(self) -> None:
        partitions = PartitionRange.from_date_range(
            "events", dt.date(2026, 11, 15), dt.date(2027, 2, 1)
        )

        assert [(p.name, p.lower, p.upper) for p in partitions] == [
            ("events_p202611", "2026-11-01 00:00:00+00", "2026-12-01 00:00:00+00"),
            ("events_p202612", "2026-12-01 00:00:00+00", "2027-01-01 00:00:00+00"),
            ("events_p202701", "2027-01-01 00:00:00+00", "2027-02-01 00:00:00+00"),
        ]

    def test_daily_and_yearly_partitions_are_named_by_their_period(self) -> None:
        daily = PartitionRange.from_date_range(
            "events", dt.date(2026, 2, 28), dt.date(2026, 3, 2), PartitionInterval.parse(text="day")
        )
        yearly = PartitionRange.from_date_range(
            "events", dt.date(2026, 6, 1), dt.date(2027, 6, 1), "year"
        )

        assert [p.name for p in daily] == ["events_p20260228", "events_p20260301"]
        assert [(p.name, p.lower, p.upper) for p in yearly] == [
            ("events_p2026", "2026-01-01 00:00:00+00", "2027-01-01 00:00:00+00"),
            ("events_p2027", "2027-01-01 00:00:00+00", "2028-01-01 00:00:00+00"),
        ]

    def test_a_datetime_bound_is_read_as_its_date(self) -> None:
        start = dt.datetime(2026, 1, 31, 23, 0, tzinfo=dt.UTC)

        (partition,) = PartitionRange.from_date_range("events", start, dt.date(2026, 2, 1))

        assert partition.name == "events_p202601"

    def test_an_empty_or_reversed_range_yields_nothing(self) -> None:
        march = dt.date(2026, 3, 1)
        assert PartitionRange.from_date_range("events", march, march) == ()
        assert PartitionRange.from_date_range("events", march, dt.date(2026, 1, 1)) == ()

    def test_an_unknown_interval_is_refused(self) -> None:
        start, end = dt.date(2026, 1, 1), dt.date(2026, 2, 1)
        with pytest.raises(ValueError, match="interval is not one of"):
            PartitionRange.from_date_range("events", start, end, "week")

    def test_a_partition_name_over_63_bytes_is_refused(self) -> None:
        table = "t" * 56

        start, end = dt.date(2026, 1, 1), dt.date(2026, 1, 2)
        with pytest.raises(ValueError, match="longer than the 63 bytes"):
            PartitionRange.from_date_range(table, start, end, "day")
