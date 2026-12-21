"""DynamoDB source builder — FromDynamoDB."""

from __future__ import annotations

import re
from typing import Any

from loom.core.errors import InvalidValue
from loom.core.expr.nodes import AndExpr, ExprNode
from loom.etl.declarative.source._specs import (
    DynamoDBSourceSpec,
    ExtraFieldsMode,
    validate_source_limit,
)
from loom.etl.schema._model import SchemaContract, resolve_schema
from loom.etl.schema._schema import ColumnSchema

_TABLE_RE = re.compile(r"^[a-zA-Z0-9_.\-]{3,255}$")


class FromDynamoDB:
    """Declare a DynamoDB table as an ETL source.

    Args:
        table: DynamoDB table name.  Must match ``^[a-zA-Z0-9_.\\-]{3,255}$``.

    Examples::

        # Full snapshot with param-driven filter
        FromDynamoDB("orders").where(col("status") == "active")

        # Snapshot with schema — same contract as FromTable / FromMongo
        FromDynamoDB("orders").with_schema((
            ColumnSchema("order_id", LoomDtype.UTF8, nullable=False),
            ColumnSchema("status",   LoomDtype.UTF8),
            ColumnSchema("amount",   LoomDtype.FLOAT64),
        ))

        # Large tables — parallel segmented scan
        FromDynamoDB("orders").parallel_scan(8)
    """

    __slots__ = (
        "_table",
        "_filter",
        "_columns",
        "_schema",
        "_extra_fields_mode",
        "_batch_size",
        "_limit",
        "_consistent_read",
        "_total_segments",
    )

    def __init__(self, table: str) -> None:
        if not _TABLE_RE.match(table):
            raise InvalidValue(
                "Invalid DynamoDB table name. "
                "Only letters, digits, underscores, dots and hyphens are allowed "
                "(3-255 characters)."
            )
        self._table: str = table
        self._filter: ExprNode | None = None
        self._columns: tuple[str, ...] = ()
        self._schema: tuple[ColumnSchema, ...] = ()
        self._extra_fields_mode = ExtraFieldsMode.IGNORE
        self._batch_size: int = 1_000
        self._limit: int | None = None
        self._consistent_read: bool = False
        self._total_segments: int | None = None

    def where(self, filter: ExprNode) -> FromDynamoDB:
        """Filter items using the col()/params DSL — pushed down as a ``FilterExpression``.

        Multiple ``.where()`` calls are AND-ed together.
        Values may reference params such as ``params.run_date``.
        """
        combined = AndExpr(left=self._filter, right=filter) if self._filter is not None else filter
        return self._clone(_filter=combined)

    def columns(self, *names: str) -> FromDynamoDB:
        """Select DynamoDB attributes to read on the server.

        Each name is aliased as a single attribute, including names with dots.
        The step receives only these attributes, in the given order. Without a
        declaration, attributes missing from the inference sample are registered
        as String. This selection makes ``on_extra_fields()`` inert.

        Raises:
            InvalidValue: If no names are given or any name is blank.
        """
        if not names:
            raise InvalidValue("FromDynamoDB.columns() requires at least one column name.")
        if any(not name.strip() for name in names):
            raise InvalidValue("FromDynamoDB.columns() names must be non-empty.")
        return self._clone(_columns=names)

    def with_schema(self, schema: SchemaContract) -> FromDynamoDB:
        """Attach a Loom schema contract — same form as ``FromTable.with_schema()``.

        Fields declared as :attr:`~loom.etl.schema.LoomDtype.UTF8` are
        pre-serialized to a JSON string when the DynamoDB value is a complex
        type (map / list). Declared integer, float, boolean, date, datetime and time
        columns convert value by value: a value that does not convert reads as
        null and counts in ``refused_values``, whatever the batch size, and its
        row is flagged up to the per-batch flag cap. Other declared types
        (decimal, duration, binary, categorical, enum) are cast by Polars. A datetime without an
        offset is UTC and is cut to the column's time unit; one outside the
        unit's range is refused. A ``Time`` column keeps the clock time as
        written and drops any UTC offset, like PostgreSQL ``timetz::time``;
        declare a ``Datetime`` to keep the instant.

        Args:
            schema: Either a ``tuple[ColumnSchema, ...]`` or an annotated class
                    (plain Python, ``dataclass``, or ``msgspec.Struct``) whose
                    fields define the item contract.
        """
        return self._clone(_schema=resolve_schema(schema))

    def on_extra_fields(self, mode: ExtraFieldsMode | str) -> FromDynamoDB:
        """Control how item attributes absent from the schema are handled.

        This policy applies only to reads without ``columns()``.
        """
        return self._clone(_extra_fields_mode=ExtraFieldsMode(mode))

    def batch_size(self, n: int) -> FromDynamoDB:
        """Override the DynamoDB scan page size (``Limit`` per page, 1–10 000)."""
        if isinstance(n, bool) or not isinstance(n, int) or not 1 <= n <= 10_000:
            raise InvalidValue("batch_size must be an integer between 1 and 10000")
        return self._clone(_batch_size=n)

    def limit(self, n: int) -> FromDynamoDB:
        """Limit the number of items returned — for dev/CI only."""
        validate_source_limit(n)
        return self._clone(_limit=n)

    def consistent_read(self, enabled: bool = True) -> FromDynamoDB:  # noqa: FBT001, FBT002
        """Opt in to strongly consistent scan reads.

        Off by default: eventually consistent reads cost half as much and are
        sufficient for snapshot ETL.  Enable only when the pipeline must see
        writes committed immediately before the scan.
        """
        return self._clone(_consistent_read=enabled)

    def parallel_scan(self, total_segments: int) -> FromDynamoDB:
        """Enable DynamoDB parallel ``Scan`` with ``TotalSegments`` segments (2–64).

        Each segment is paged by a dedicated worker thread, multiplying scan
        throughput on large tables.  Item ordering is not guaranteed — but a
        DynamoDB ``Scan`` never guarantees ordering anyway, so combining with
        ``.limit()`` only affects *which* items are returned, never
        correctness: the global limit is still enforced across all segments.
        """
        if not 2 <= total_segments <= 64:
            raise InvalidValue("parallel_scan total_segments must be between 2 and 64")
        return self._clone(_total_segments=total_segments)

    def _to_spec(self, alias: str) -> DynamoDBSourceSpec:
        return DynamoDBSourceSpec(
            alias=alias,
            table=self._table,
            filter=self._filter,
            columns=self._columns,
            schema=self._schema,
            extra_fields_mode=self._extra_fields_mode,
            batch_size=self._batch_size,
            limit=self._limit,
            consistent_read=self._consistent_read,
            total_segments=self._total_segments,
        )

    def _clone(self, **overrides: Any) -> FromDynamoDB:
        new = object.__new__(FromDynamoDB)
        for slot in self.__slots__:
            object.__setattr__(new, slot, overrides.get(slot, getattr(self, slot)))
        return new

    def __repr__(self) -> str:
        return f"FromDynamoDB({self._table!r})"


__all__ = ["FromDynamoDB"]
