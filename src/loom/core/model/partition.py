"""Range partitioning of a row-scoped table: its declaration and the partitions that cover a period.

A model declares ``__partition_by__ = ("RANGE", "<column>")`` on a ``DateTime``
column of its primary key. Partitions are created ahead of time, one per day,
month or year, and are named deterministically after the table and the period
they hold: ``<table>_p<YYYY>``, ``<table>_p<YYYYMM>`` or ``<table>_p<YYYYMMDD>``.
Bounds are midnight UTC; a ``timestamp without time zone`` column reads them as
plain midnight.
"""

from __future__ import annotations

import datetime as dt
from dataclasses import dataclass
from enum import StrEnum
from typing import Self

from loom.core.errors import InvalidValue
from loom.core.schema_names import MAX_IDENTIFIER_LENGTH


class PartitionInterval(StrEnum):
    """The calendar period a partition covers."""

    DAY = "day"
    MONTH = "month"
    YEAR = "year"

    @classmethod
    def parse(cls, text: str) -> Self:
        """Read a supported interval or raise InvalidValue listing the valid names."""
        try:
            return cls(text)
        except ValueError:
            raise InvalidValue(f"interval is not one of {tuple(map(str, cls))}") from None

    def floor(self, day: dt.date) -> dt.date:
        """Return the first day of the period containing day."""
        if self is PartitionInterval.YEAR:
            return day.replace(month=1, day=1)
        if self is PartitionInterval.MONTH:
            return day.replace(day=1)
        return day

    def following(self, period: dt.date) -> dt.date:
        """Return the first day of the next period."""
        if self is PartitionInterval.YEAR:
            return period.replace(year=period.year + 1)
        if self is PartitionInterval.MONTH:
            carry, month = divmod(period.month, 12)
            return period.replace(year=period.year + carry, month=month + 1)
        return period + dt.timedelta(days=1)

    @property
    def suffix(self) -> str:
        """Return the strftime pattern used for this interval's partition names."""
        if self is PartitionInterval.DAY:
            return "%Y%m%d"
        if self is PartitionInterval.MONTH:
            return "%Y%m"
        return "%Y"


@dataclass(frozen=True, slots=True)
class RangePartition:
    """A table partitioned by range over its declared column."""

    column: str


@dataclass(frozen=True, slots=True)
class PartitionRange:
    """One named partition with half-open bounds [lower, upper)."""

    name: str
    lower: str
    upper: str

    @classmethod
    def from_period(cls, table: str, period: dt.date, interval: PartitionInterval) -> Self:
        """Build the partition of table starting at period."""
        return cls._from_bounds(table, period, interval.following(period), interval)

    @classmethod
    def from_date_range(
        cls,
        table: str,
        start: dt.date | str,
        end: dt.date | str,
        interval: PartitionInterval | str = PartitionInterval.MONTH,
    ) -> tuple[Self, ...]:
        """Build partitions from the period holding start up to end, exclusive.

        Raises:
            InvalidValue: If the interval is unknown or a partition name exceeds
                the Postgres identifier length.
        """
        start_date = as_date(start)
        interval = PartitionInterval.parse(interval)
        period = interval.floor(start_date)
        stop = as_date(end)
        partitions: list[Self] = []
        while period < stop:
            following = interval.following(period)
            partitions.append(cls._from_bounds(table, period, following, interval))
            period = following
        return tuple(partitions)

    @classmethod
    def _from_bounds(
        cls, table: str, lower: dt.date, upper: dt.date, interval: PartitionInterval
    ) -> Self:
        return cls(cls.name_for(table, lower, interval), cls._bound(lower), cls._bound(upper))

    @staticmethod
    def name_for(table: str, period: dt.date, interval: PartitionInterval | str) -> str:
        """Return the partition name without computing its bounds.

        Raises:
            KeyError: If the interval is unknown.
            InvalidValue: If the name exceeds the Postgres identifier length.
        """
        try:
            suffix = PartitionInterval(interval).suffix
        except ValueError:
            raise KeyError(interval) from None
        name = f"{table}_p{period.strftime(suffix)}"
        if len(name.encode()) > MAX_IDENTIFIER_LENGTH:
            raise InvalidValue(
                f"a partition name is longer than the {MAX_IDENTIFIER_LENGTH} bytes "
                "Postgres keeps; shorten the table name"
            )
        return name

    @staticmethod
    def _bound(day: dt.date) -> str:
        return f"{day.isoformat()} 00:00:00+00"


def as_date(value: dt.date | str) -> dt.date:
    """Read an ISO date string, or a ``datetime``, as a date."""
    if isinstance(value, str):
        return dt.date.fromisoformat(value)
    return value.date() if isinstance(value, dt.datetime) else value
