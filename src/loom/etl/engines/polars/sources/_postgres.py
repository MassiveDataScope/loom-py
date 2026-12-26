"""Postgres source reader."""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final, Self, override
from uuid import UUID

import polars as pl
import pyarrow as pa

from loom.core.errors import InvalidType, InvalidUse
from loom.core.expr.nodes import EqExpr, NeExpr
from loom.etl.declarative.expr._predicate_dialect import (
    ComparisonKind,
    PredicateRefs,
)
from loom.etl.declarative.expr._sql_dialect import SqlPredicateDialect
from loom.etl.declarative.source import SourceSpec, TableSourceSpec
from loom.etl.engines.polars._declared_read import PolarsDeclaredRead
from loom.etl.engines.polars._json_decoder import JsonDecoder
from loom.etl.engines.polars._postgres_connection import PostgresAccess
from loom.etl.ports import SourceReader
from loom.etl.schema import ColumnSchema, JsonMismatch, ListType, StructType

if TYPE_CHECKING:
    from adbc_driver_manager import dbapi

_TEXT_TYPES: Final = frozenset({"text", "varchar", "bpchar"})
_UUID: Final = "uuid"
_MONEY_TYPES: Final = frozenset({"money", "_money"})
_MAX_DECIMAL_PRECISION: Final = 38
_TYPMOD_OFFSET: Final = 4


@dataclass(frozen=True, slots=True)
class _PostgresColumn:
    """A column as Postgres describes it, and how it is brought into Polars."""

    name: str
    type_name: str
    arrow_type: pa.DataType
    typmod: int

    @classmethod
    def from_field(cls, field: pa.Field) -> Self:
        metadata = field.metadata or {}
        return cls(
            name=field.name,
            type_name=metadata.get(b"POSTGRESQL:type", b"").decode(),
            arrow_type=field.type,
            typmod=int(metadata.get(b"POSTGRESQL:typmod", -1)),
        )

    def selected(self, table: str) -> str:
        """The expression selecting the column, as text where Arrow has no usable type.

        Raises:
            InvalidType: When the column is an ``interval``, which Polars does not read.
        """
        quoted = PostgresPredicateDialect.quote_identifier(self.name)
        is_list = pa.types.is_list(self.arrow_type)
        leaf = self.arrow_type.value_type if is_list else self.arrow_type
        array = "[]" if is_list else ""
        if leaf == pa.month_day_nano_interval():
            raise InvalidType(
                f"Table {table!r}: column {self.name!r} is an interval, which Polars cannot "
                "read; leave it out with .columns()"
            )
        if self.type_name in _MONEY_TYPES:
            return f"{quoted}::numeric{array}::text{array} AS {quoted}"
        if isinstance(leaf, pa.BaseExtensionType):
            return f"{quoted}::text{array} AS {quoted}"
        return quoted

    @property
    def decimal(self) -> pl.Decimal | None:
        """The dtype of a ``numeric`` Polars holds exactly, ``None`` to keep its text."""
        if self.type_name != "numeric" or self.typmod < _TYPMOD_OFFSET:
            return None
        precision, scale = divmod(self.typmod - _TYPMOD_OFFSET, 1 << 16)
        if precision > _MAX_DECIMAL_PRECISION or scale > precision:
            return None
        return pl.Decimal(precision, scale)


class PostgresPredicateDialect(SqlPredicateDialect):
    """Render predicates with bound parameters, matching the rows Polars matches.

    Args:
        params: Parameters of the run.
        column_types: Postgres type name of each column a predicate names.
    """

    def __init__(self, params: object, column_types: Mapping[str, str]) -> None:
        super().__init__(params)
        self._column_types = column_types
        self.parameters: list[object] = []

    @override
    def comparison(self, kind: ComparisonKind, column: str, value: object) -> str:
        operator = self._OPERATORS[kind]
        if value is None:
            return f"{self.quote_identifier(column)} {operator} NULL"
        operand = self._operand_column(column, value, ordered=kind not in (EqExpr, NeExpr))
        return f"{operand} {operator} {self._bind(column, value)}"

    @override
    def in_(self, column: str, values: tuple[object, ...]) -> str:
        present = tuple(value for value in values if value is not None)
        if not present:
            return f"CASE WHEN {self.quote_identifier(column)} IS NOT NULL THEN FALSE END"
        operand = self._operand_column(column, present[0], ordered=False)
        return f"{operand} IN ({', '.join(self._bind(column, value) for value in present)})"

    @classmethod
    @override
    def _column(cls, term: object) -> str:
        return super(SqlPredicateDialect, cls)._column(term)

    def _operand_column(self, column: str, value: object, *, ordered: bool) -> str:
        """The left side: text compared by code point, as Polars compares strings."""
        quoted = self.quote_identifier(column)
        column_type = self._column_types[column]
        if not isinstance(value, str | UUID) or column_type == _UUID:
            return quoted
        if column_type in _MONEY_TYPES:
            quoted = f"{quoted}::numeric"
        text = quoted if column_type in _TEXT_TYPES else f"{quoted}::text"
        return f'{text} COLLATE "C"' if ordered else text

    def _bind(self, column: str, value: object) -> str:
        if isinstance(value, str):
            value = str.__str__(value)
        elif isinstance(value, UUID):
            value = str(value)
        self.parameters.append(value)
        placeholder = f"${len(self.parameters)}"
        if isinstance(value, str) and self._column_types[column] == _UUID:
            return f"CAST({placeholder} AS uuid)"
        return placeholder


@dataclass(frozen=True, slots=True)
class PostgresSelection:
    """Columns of one table as a read selects them, described by Postgres.

    Args:
        table: Logical table.
        columns: The selected columns.
        types: Postgres type name of every described column.
    """

    table: str
    columns: tuple[_PostgresColumn, ...]
    types: Mapping[str, str]

    @classmethod
    def describe(
        cls,
        cursor: dbapi.Cursor,
        table: str,
        names: Sequence[str],
        filtered: Iterable[str] = (),
    ) -> Self:
        """Describe *names* of *table*, or every column, without reading rows.

        Args:
            cursor: Cursor of the transaction.
            table: Logical table.
            names: Columns to select; empty selects every column.
            filtered: Columns a predicate names, described and not selected.
        """
        described_columns = dict.fromkeys((*names, *filtered)) if names else ()
        described = ", ".join(map(PostgresPredicateDialect.quote_identifier, described_columns))
        schema = cursor.adbc_execute_schema(
            f"SELECT {described or '*'} FROM {PostgresPredicateDialect.quote_identifier(table)}"  # noqa: S608
        )
        columns = {field.name: _PostgresColumn.from_field(field) for field in schema}
        return cls(
            table=table,
            columns=tuple(columns[name] for name in names or columns),
            types={name: column.type_name for name, column in columns.items()},
        )

    @property
    def query(self) -> str:
        """The ``SELECT`` of the columns.

        Raises:
            InvalidType: When a column is an ``interval``.
        """
        projection = ", ".join(column.selected(self.table) for column in self.columns)
        quoted = PostgresPredicateDialect.quote_identifier(self.table)
        return f"SELECT {projection} FROM {quoted}"  # noqa: S608

    def frame(self, rows: pa.Table) -> pl.DataFrame:
        """The fetched *rows* in the dtypes the table is read with."""
        return pl.DataFrame(rows).with_columns(
            pl.col(column.name).cast(column.decimal)
            for column in self.columns
            if column.decimal is not None
        )


class PostgresTableReader(SourceReader):
    """Read the tables of one Postgres store in Arrow, filtering and projecting in Postgres.

    Args:
        access: Connections of the store.
    """

    def __init__(self, access: PostgresAccess) -> None:
        self._access = access

    def read(self, spec: SourceSpec, params_instance: Any, /) -> pl.LazyFrame:
        """Read the table of *spec* from its store.

        Args:
            spec: Compiled table source specification.
            params_instance: Concrete params for current run.

        Returns:
            Lazy frame over the rows read.

        Raises:
            InvalidType: When *spec* is not a table source or selects an ``interval``.
            InvalidUse: When a predicate names a nested field, or a row-level security
                policy would filter the rows.
        """
        if not isinstance(spec, TableSourceSpec):
            raise InvalidType(f"PostgresTableReader does not support source kind {spec.kind!r}.")
        frame = self._fetch(spec, params_instance)
        declared = PolarsDeclaredRead(schema=spec.read_schema, json_columns=spec.json_columns)
        return declared.apply(self._decode_nested(frame, spec.read_schema).lazy())

    def _fetch(self, spec: TableSourceSpec, params_instance: Any) -> pl.DataFrame:
        table = spec.table_ref.ref
        names = spec.columns or tuple(column.name for column in spec.full_schema)
        filtered = PredicateRefs(spec.predicates).columns
        if nested := [name for name in filtered if "." in name]:
            raise InvalidUse(
                f"Table {table!r}: where() names the nested field {nested[0]!r}, which is "
                "not filtered in Postgres; filter it in the step"
            )
        with self._access.read_only(table) as cursor:
            selection = PostgresSelection.describe(cursor, table, names, filtered)
            dialect = PostgresPredicateDialect(params_instance, selection.types)
            query = selection.query
            if predicates := [dialect.render(predicate) for predicate in spec.predicates]:
                query += " WHERE " + " AND ".join(f"({predicate})" for predicate in predicates)
            cursor.execute(query, parameters=dialect.parameters or None)
            rows = cursor.fetch_arrow_table()
        return selection.frame(rows)

    @staticmethod
    def _decode_nested(frame: pl.DataFrame, schema: tuple[ColumnSchema, ...]) -> pl.DataFrame:
        """Decode the ``json`` text of the columns declared as a struct or a list."""
        return frame.with_columns(
            JsonDecoder.of(column.dtype, JsonMismatch.FAIL).decode(pl.col(column.name))
            for column in schema
            if isinstance(column.dtype, StructType | ListType)
            and frame.schema.get(column.name) == pl.String
        )


__all__ = ["PostgresPredicateDialect", "PostgresSelection", "PostgresTableReader"]
