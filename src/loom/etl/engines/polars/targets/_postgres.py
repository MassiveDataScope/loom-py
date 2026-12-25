"""Postgres target writer: one upsert in one transaction."""

from __future__ import annotations

import logging
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final, Self
from uuid import uuid4

import msgspec
import polars as pl

from loom.core.errors import InvalidType, InvalidUse, InvalidValue
from loom.core.model.enums import StoreFill
from loom.core.model.introspection import ModelDeclaration
from loom.etl.declarative.target import TargetSpec
from loom.etl.declarative.target._table import UpsertSpec
from loom.etl.engines.polars._postgres_connection import PostgresAccess
from loom.etl.engines.polars._schema import PolarsPhysicalSchema
from loom.etl.engines.polars._upsert_rows import UpsertRows
from loom.etl.engines.polars.sources._postgres import PostgresPredicateDialect, PostgresSelection
from loom.etl.event import ETLEvent, ETLKey
from loom.etl.ports import TargetWriter
from loom.etl.schema._schema import SchemaNotFoundError, StructType

if TYPE_CHECKING:
    from adbc_driver_manager import dbapi
    from polars.datatypes import DataTypeClass

    from loom.etl.lineage._records import WriteContext
    from loom.etl.schema import ModelTable

_log = logging.getLogger(__name__)
_DOCUMENTS: Final = msgspec.json.Encoder(decimal_format="number")
_JSON_TYPES: Final = frozenset({"json", "jsonb"})
_INTERVAL: Final = "interval"
_quoted: Final = PostgresPredicateDialect.quote_identifier

_COLUMNS_SQL: Final = (
    "SELECT a.attname::text, format_type(a.atttypid, -1), a.attgenerated <> '' "
    "FROM pg_attribute a WHERE a.attrelid = to_regclass($1) "
    "AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum"
)
"""The type without its modifier: an explicit cast to ``varchar(n)`` truncates silently."""

_UNIQUE_SQL: Final = (
    "SELECT array_agg(a.attname::text) FROM pg_index i "
    "CROSS JOIN LATERAL unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, position) "
    "JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum "
    "WHERE i.indrelid = to_regclass($1) AND i.indisunique AND i.indimmediate AND i.indisvalid "
    "AND i.indpred IS NULL AND i.indexprs IS NULL AND k.position <= i.indnkeyatts "
    "GROUP BY i.indexrelid"
)
"""The column sets ``ON CONFLICT`` can infer: whole, immediate, valid unique indexes."""


@dataclass(frozen=True, slots=True)
class _TargetColumn:
    """A column of the target table.

    Args:
        name: Column name.
        type_name: Postgres type, as ``format_type`` names it.
        generated: Whether Postgres computes it, so it is never written.
    """

    name: str
    type_name: str
    generated: bool

    @property
    def is_json(self) -> bool:
        return self.type_name in _JSON_TYPES

    def cast(self, row: str) -> str:
        """The value of the column in *row*, cast to the column's type."""
        return f"{row}.{_quoted(self.name)}::{self.type_name}"

    def comparable(self, row: str) -> str:
        """The column of *row* in a type with equality: ``json`` has none, ``jsonb`` has."""
        value = f"{row}.{_quoted(self.name)}"
        return f"{value}::jsonb" if self.is_json else value


@dataclass(frozen=True, slots=True)
class _PostgresTarget:
    """The target table of one write, as Postgres describes it before the rows are collected."""

    table: str
    columns: Mapping[str, _TargetColumn]

    @classmethod
    def describe(cls, cursor: dbapi.Cursor, table: str) -> Self:
        """Describe *table*, found by the ``search_path`` of the role.

        Raises:
            SchemaNotFoundError: When the table does not exist.
        """
        cursor.execute(_COLUMNS_SQL, parameters=(_quoted(table),))
        columns = {name: _TargetColumn(name, *rest) for name, *rest in cursor.fetchall()}
        if not columns:
            raise SchemaNotFoundError(
                f"Destination table does not yet exist: {table}. The ETL never creates a "
                "Postgres table; create it with a migration."
            )
        return cls(table, columns)

    def require_unique(self, cursor: dbapi.Cursor, keys: Sequence[str]) -> None:
        """Check that *keys* are the columns of a primary key or unique index.

        Raises:
            InvalidValue: When they match none, which ``ON CONFLICT`` needs.
        """
        cursor.execute(_UNIQUE_SQL, parameters=(_quoted(self.table),))
        if any(set(columns) == set(keys) for (columns,) in cursor.fetchall()):
            return
        raise InvalidValue(
            f"Table {self.table!r}: the upsert keys ({', '.join(keys)}) match no primary key "
            "or unique constraint of the table"
        )

    def written(self, names: Iterable[str]) -> tuple[str, ...]:
        """The *names* an upsert writes: columns of the table Postgres does not generate.

        Raises:
            InvalidType: When one of *names* is an ``interval`` column.
        """
        present = tuple(name for name in names if name in self.columns)
        for name in present:
            if self.columns[name].type_name.startswith(_INTERVAL):
                raise InvalidType(
                    f"Table {self.table!r}: column {name!r} is an interval, which the ETL does "
                    "not write; leave it out of the frame"
                )
        return tuple(name for name in present if not self.columns[name].generated)

    def schema_of(
        self, cursor: dbapi.Cursor, names: Sequence[str], model: ModelTable | None
    ) -> PolarsPhysicalSchema:
        """The schema *names* are collected as: the *model*'s, else the one they are read with."""
        if model is not None:
            fields = tuple(column for column in model.schema if column.name in names)
            return PolarsPhysicalSchema.of_model(StructType.of_columns(fields))
        selection = PostgresSelection.describe(cursor, self.table, names)
        cursor.execute(f"{selection.query} LIMIT 0")
        return PolarsPhysicalSchema(selection.frame(cursor.fetch_arrow_table()).schema)


@dataclass(frozen=True, slots=True)
class StagingTable:
    """The temporary table that holds the rows of one upsert inside its transaction."""

    name: str

    @classmethod
    def load(
        cls, cursor: dbapi.Cursor, rows: pl.DataFrame, columns: Mapping[str, _TargetColumn]
    ) -> Self:
        """Stage *rows*, structs and ``json`` lists written as JSON text.

        Args:
            cursor: Cursor of the write's transaction.
            rows: The collected rows.
            columns: The columns of the target table.
        """
        staging = cls(f"loom_stage_{uuid4().hex}")
        documents = [
            cls._as_json(rows[name])
            for name, dtype in rows.schema.items()
            if name in columns and cls._is_document(dtype, columns[name])
        ]
        cursor.adbc_ingest(
            staging.name, rows.with_columns(documents).to_arrow(), mode="create", temporary=True
        )
        return staging

    @property
    def source(self) -> str:
        """The staged rows as a ``FROM`` item named ``s``."""
        return f"{_quoted(self.name)} AS s"

    @classmethod
    def _is_document(cls, dtype: pl.DataType | DataTypeClass, column: _TargetColumn) -> bool:
        if isinstance(dtype, pl.Struct):
            return True
        if isinstance(dtype, pl.List | pl.Array):
            return column.is_json or cls._is_document(dtype.inner, column)
        return False

    @staticmethod
    def _as_json(values: pl.Series) -> pl.Series:
        documents = [
            None if value is None else _DOCUMENTS.encode(value).decode()
            for (value,) in values.to_frame().iter_rows()
        ]
        return pl.Series(values.name, documents, dtype=pl.String)


@dataclass(frozen=True, slots=True)
class _StagedUpsert:
    """The statements that merge the staged rows into the target table.

    Args:
        target: The described target table.
        staging: The staged rows.
        spec: The upsert written.
        written: Columns inserted, the delete flag not among them.
    """

    target: _PostgresTarget
    staging: StagingTable
    spec: UpsertSpec
    written: tuple[str, ...]

    def refuse_repeated_keys(self, cursor: dbapi.Cursor) -> None:
        """Refuse a key two staged rows carry, flagged or not; a null matches nothing.

        Raises:
            InvalidValue: When a key is repeated.
        """
        values = [self.target.columns[key].cast("s") for key in self.spec.keys]
        present = " AND ".join(f"s.{_quoted(key)} IS NOT NULL" for key in self.spec.keys)
        cursor.execute(
            f"SELECT 1 FROM {self.staging.source} WHERE {present} "  # noqa: S608
            f"GROUP BY {', '.join(values)} HAVING count(*) > 1 LIMIT 1"
        )
        if cursor.fetchone() is not None:
            raise InvalidValue(
                f"Table {self.target.table!r}: two rows of the upsert have the same value of "
                f"the keys ({', '.join(self.spec.keys)}); each key can appear once"
            )

    def delete_flagged(self, cursor: dbapi.Cursor) -> None:
        """Delete the rows the flagged staged rows match."""
        flag = self.spec.delete_flag
        if flag is None:
            return
        matched = " AND ".join(
            f"t.{_quoted(key)} = {self.target.columns[key].cast('s')}" for key in self.spec.keys
        )
        cursor.execute(
            f"DELETE FROM {_quoted(self.target.table)} AS t USING {self.staging.source} "  # noqa: S608
            f"WHERE {matched} AND s.{_quoted(flag)}"
        )

    def merge(self, cursor: dbapi.Cursor) -> None:
        """Insert the unflagged rows in key order, updating the matches that change.

        Raises:
            InvalidValue: When ``update_only`` names a column the upsert does not write.
        """
        flag = self.spec.delete_flag
        kept = "" if flag is None else f" WHERE s.{_quoted(flag)} IS NOT TRUE"
        values = ", ".join(self.target.columns[name].cast("s") for name in self.written)
        keys = ", ".join(self.target.columns[key].cast("s") for key in self.spec.keys)
        cursor.execute(
            f"INSERT INTO {_quoted(self.target.table)} AS t "  # noqa: S608
            f"({', '.join(map(_quoted, self.written))}) "
            f"SELECT {values} FROM {self.staging.source}{kept} ORDER BY {keys} "
            f"ON CONFLICT ({', '.join(map(_quoted, self.spec.keys))}) {self._on_match()}"
        )

    def _on_match(self) -> str:
        updated = self.spec.update_columns(self.written)
        unwritten = [name for name in updated if name not in self.written]
        if unwritten:
            raise InvalidValue(
                f"Table {self.target.table!r}: update_only names {', '.join(unwritten)}, which "
                "the frame and the table do not both carry as a writable column"
            )
        if not updated:
            return "DO NOTHING"
        assigned = [f"{_quoted(name)} = excluded.{_quoted(name)}" for name in updated]
        assigned += [f"{_quoted(name)} = now()" for name in self._touched()]
        compared = [self.target.columns[name] for name in updated]
        before = ", ".join(column.comparable("t") for column in compared)
        after = ", ".join(column.comparable("excluded") for column in compared)
        return (
            f"DO UPDATE SET {', '.join(assigned)} WHERE ROW({before}) IS DISTINCT FROM ROW({after})"
        )

    def _touched(self) -> tuple[str, ...]:
        """The model's ``server_onupdate=NOW`` columns the upsert does not write itself."""
        if self.spec.model is None:
            return ()
        excluded = {*self.written, *self.spec.keys, *self.spec.never_update}
        return tuple(
            name
            for name, fill in ModelDeclaration.update_fills(self.spec.model).items()
            if fill is StoreFill.NOW
            and name not in excluded
            and name in self.target.columns
            and not self.target.columns[name].generated
        )


class PostgresTableWriter(TargetWriter):
    """Upsert into the tables of one Postgres store, never creating or altering them.

    Args:
        access: Connections of the store.
    """

    def __init__(self, access: PostgresAccess) -> None:
        self._access = access

    def write(
        self,
        frame: Any,
        spec: TargetSpec,
        params_instance: Any,
        /,
        *,
        streaming: bool = False,
        write_ctx: WriteContext | None = None,
    ) -> None:
        """Upsert *frame* into the table of *spec* in one transaction.

        The frame is collected before that transaction opens, so a long plan holds no
        lock on the table.

        Args:
            frame: Lazy frame the step returned, with the delete-flag column when named.
            spec: Compiled upsert specification.
            params_instance: Not read.
            streaming: Not read.
            write_ctx: Not read; no audit column is stamped.

        Raises:
            InvalidUse: When *spec* is not an upsert, or a row-level security policy
                applies to the role.
            SchemaNotFoundError: When the table does not exist.
            InvalidValue: When the keys match no unique constraint, or repeat in the frame,
                or a constraint or a column type refuses a row.
            InvalidType: When the frame carries an ``interval`` column.
            UpsertDeleteFlagError: When the delete flag is not usable.
        """
        if not isinstance(spec, UpsertSpec):
            raise InvalidUse(f"A Postgres table accepts upsert only, got {type(spec).__name__}.")
        table = spec.table_ref.ref
        rows = UpsertRows(frame, spec)
        with self._access.read_only(table) as cursor:
            target = _PostgresTarget.describe(cursor, table)
            schema = self._schema(cursor, target, rows)
        collected = rows.collect_as(schema)
        if collected.is_empty():
            _log.warning(ETLEvent.WRITE_PRODUCED_NO_ROWS, extra={ETLKey.TABLE: table})
            return
        written = tuple(name for name in collected.columns if name != spec.delete_flag)
        with self._access.read_write(table) as cursor:
            staging = StagingTable.load(cursor, collected, target.columns)
            upsert = _StagedUpsert(target, staging, spec, written)
            upsert.refuse_repeated_keys(cursor)
            upsert.delete_flagged(cursor)
            upsert.merge(cursor)

    @staticmethod
    def _schema(
        cursor: dbapi.Cursor, target: _PostgresTarget, rows: UpsertRows
    ) -> PolarsPhysicalSchema:
        """The schema *rows* are collected as, once *target* is known to accept them."""
        spec = rows.spec
        rows.require_flag_absent_from(
            PolarsPhysicalSchema(pl.Schema(dict.fromkeys(target.columns, pl.Null)))
        )
        written = target.written(rows.frame.collect_schema().names())
        target.require_unique(cursor, spec.keys)
        absent = [key for key in spec.keys if key not in written]
        if absent:
            raise InvalidValue(
                f"Table {target.table!r}: the frame carries no writable column for the upsert keys "
                f"({', '.join(absent)})"
            )
        return target.schema_of(cursor, written, spec.model_table)


__all__ = ["PostgresTableWriter", "StagingTable"]
