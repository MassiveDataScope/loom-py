"""MongoDB source builder."""

from __future__ import annotations

import re
import warnings
from typing import Any

from loom.core.errors import InvalidValue
from loom.core.expr.nodes import AndExpr, ExprNode
from loom.etl.declarative.source._specs import (
    ExtraFieldsMode,
    MongoSourceSpec,
    validate_source_limit,
)
from loom.etl.schema._model import SchemaContract, resolve_schema
from loom.etl.schema._schema import ColumnSchema

_COLLECTION_RE = re.compile(r"^[a-zA-Z0-9_\-]+$")


class FromMongo:
    """Declare a MongoDB collection as an ETL source.

    Deprecated, and removed in 13.0.0: route the table to a ``backend: mongo``
    store with ``store:`` in ``storage.tables`` and declare it with ``FromTable``.

    Args:
        collection: MongoDB collection name.  Must match ``^[a-zA-Z0-9_\\-]+$``.

    Examples::

        # Full snapshot with param-driven filter
        FromMongo("orders").where(col("status") == "active")

        # Snapshot with schema — same contract as FromTable / FromFile
        FromMongo("orders").with_schema((
            ColumnSchema("order_id", LoomDtype.UTF8, nullable=False),
            ColumnSchema("status",   LoomDtype.UTF8),
            ColumnSchema("amount",   LoomDtype.FLOAT64),
        ))

        # Or pass an annotated class (plain Python, dataclass, msgspec.Struct)
        class OrderDoc:
            order_id: str
            status: str

        FromMongo("orders").with_schema(OrderDoc)
    """

    __slots__ = (
        "_collection",
        "_filter",
        "_columns",
        "_schema",
        "_extra_fields_mode",
        "_normalize_extended_json",
        "_batch_size",
        "_limit",
    )

    def __init__(self, collection: str) -> None:
        warnings.warn(
            "FromMongo is deprecated and is removed in 13.0.0: route the table to a "
            "'backend: mongo' store with 'store:' in storage.tables and declare it with FromTable.",
            DeprecationWarning,
            stacklevel=2,
        )
        if not _COLLECTION_RE.match(collection):
            raise InvalidValue(
                "Invalid MongoDB collection name. "
                "Only letters, digits, underscores and hyphens are allowed."
            )
        self._collection: str = collection
        self._filter: ExprNode | None = None
        self._columns: tuple[str, ...] = ()
        self._schema: tuple[ColumnSchema, ...] = ()
        self._extra_fields_mode = ExtraFieldsMode.IGNORE
        self._normalize_extended_json: bool = False
        self._batch_size: int = 2_000
        self._limit: int | None = None

    def where(self, filter: ExprNode) -> FromMongo:
        """Filter documents using the col()/params DSL.

        Multiple ``.where()`` calls are AND-ed together.
        Values may reference params such as ``params.run_date``.
        """
        combined = AndExpr(left=self._filter, right=filter) if self._filter is not None else filter
        return self._clone(_filter=combined)

    def columns(self, *names: str) -> FromMongo:
        """Select top-level MongoDB fields to read on the server.

        The step receives only these fields, in the given order, including
        ``_id`` only when named. Without a declaration, fields missing from the
        inference sample are registered as String. This selection makes
        ``on_extra_fields()`` inert.

        Raises:
            InvalidValue: If no names are given or a name contains ``.`` or ``$``.
        """
        if not names:
            raise InvalidValue("FromMongo.columns() requires at least one column name.")
        if any("." in name or "$" in name for name in names):
            raise InvalidValue(
                "MongoDB column names cannot contain '.' or '$'. "
                "Name the top-level field and pick sub-fields in the step."
            )
        return self._clone(_columns=names)

    def with_schema(self, schema: SchemaContract) -> FromMongo:
        """Attach a Loom schema contract — same form as ``FromTable.with_schema()``.

        Fields declared as :attr:`~loom.etl.schema.LoomDtype.UTF8` are
        pre-serialized to a JSON string when the MongoDB value is a complex
        type (dict / list). Declared integer, float, boolean, date, datetime and time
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
                    fields define the document contract.
        """
        return self._clone(_schema=resolve_schema(schema))

    def normalize_extended_json(self, enabled: bool = True) -> FromMongo:  # noqa: FBT001, FBT002
        """Flatten literal Extended JSON wrappers stored as data (``{"$date": ...}``).

        Opt-in and off by default: reinterpreting stored data is a consumer
        decision, and MongoDB 5.0+ permits ``$``-prefixed field names in stored
        documents, so a legitimate single-key ``$date``/``$oid`` subdocument
        would be reinterpreted. ``$numberDecimal`` flattens to float64
        (~15-17 significant digits) — declare a schema and cast for
        high-precision monetary columns.
        """
        return self._clone(_normalize_extended_json=enabled)

    def on_extra_fields(self, mode: ExtraFieldsMode | str) -> FromMongo:
        """Control how document fields absent from the schema are handled.

        This policy applies only to reads without ``columns()``.
        """
        return self._clone(_extra_fields_mode=ExtraFieldsMode(mode))

    def batch_size(self, n: int) -> FromMongo:
        """Override the pymongo cursor batch size (1–50 000)."""
        if isinstance(n, bool) or not isinstance(n, int) or not 1 <= n <= 50_000:
            raise InvalidValue("batch_size must be an integer between 1 and 50000")
        return self._clone(_batch_size=n)

    def limit(self, n: int) -> FromMongo:
        """Limit the number of documents returned — for dev/CI only."""
        validate_source_limit(n)
        return self._clone(_limit=n)

    def _to_spec(self, alias: str) -> MongoSourceSpec:
        return MongoSourceSpec(
            alias=alias,
            collection=self._collection,
            filter=self._filter,
            columns=self._columns,
            schema=self._schema,
            extra_fields_mode=self._extra_fields_mode,
            normalize_extended_json=self._normalize_extended_json,
            batch_size=self._batch_size,
            limit=self._limit,
        )

    def _clone(self, **overrides: Any) -> FromMongo:
        new = object.__new__(FromMongo)
        for slot in self.__slots__:
            object.__setattr__(new, slot, overrides.get(slot, getattr(self, slot)))
        return new

    def __repr__(self) -> str:
        return f"FromMongo({self._collection!r})"


__all__ = ["FromMongo"]
