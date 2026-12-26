"""Target builder types — IntoTable, IntoFile, IntoTemp, SchemaMode.

Public API — import from :mod:`loom.etl.declarative.target` or :mod:`loom.etl.declarative`.

Each ETL step declares exactly one target.  Write mode and schema mode are
set by chaining a write-intent method::

    IntoTable("staging.orders").append()
    IntoTable("staging.orders").replace()
    IntoTable("staging.orders").replace(schema_mode=SchemaMode.EVOLVE)
    IntoTable("staging.orders").replace(schema_mode=SchemaMode.OVERWRITE)
    IntoTable("staging.orders").replace_partitions("year", "month")
    IntoTable(Orders).replace_partitions()
    IntoTable("staging.orders").replace_partitions(values={"year": params.run_date.year})
    IntoTable("staging.orders").replace_by("day")
    IntoTable("staging.orders").replace_where(
        (col("year") == params.run_date.year) & (col("month") == params.run_date.month)
    )
    IntoTable("staging.orders").upsert(keys=("order_id",))
    IntoTable("staging.orders").update(keys=("order_id",), update_only=("status",))
    IntoFile("s3://exports/report_{run_date}.csv", format=Format.CSV)
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from loom.core.errors import InvalidType, InvalidValue
from loom.core.expr.nodes import (
    ExprNode,
)
from loom.core.schema import SchemaMode
from loom.etl._folder_name import TempName
from loom.etl.declarative._declared_table import DeclaredTable, TableDeclaration
from loom.etl.declarative._format import Format
from loom.etl.declarative._temp_scope import TempScope
from loom.etl.declarative._utils import _clone_slots
from loom.etl.declarative._write_options import WriteOptions
from loom.etl.declarative.expr._params import ParamExpr
from loom.etl.declarative.target._errors import UpsertDeleteFlagError
from loom.etl.declarative.target._file import FileSpec
from loom.etl.declarative.target._table import (
    AppendSpec,
    ReplaceBySpec,
    ReplacePartitionValuesSpec,
    ReplaceSpec,
    ReplaceWhereSpec,
    UpdateSpec,
    UpsertSpec,
)
from loom.etl.declarative.target._temp import TempFanInSpec, TempSpec

_IntoTableSpec = (
    AppendSpec
    | ReplaceSpec
    | ReplaceBySpec
    | ReplacePartitionValuesSpec
    | ReplaceWhereSpec
    | UpsertSpec
    | UpdateSpec
)


class IntoTable:
    """Declare a Delta table as the ETL step target.

    The write mode is set by chaining one of:
    :meth:`append`, :meth:`replace`, :meth:`replace_partitions`,
    :meth:`replace_by`, :meth:`replace_where`, :meth:`upsert`, :meth:`update`.

    Args:
        ref: Logical table reference — ``str`` or
            :class:`~loom.etl.declarative.expr.TableRef` — or a
            model, which names its table with ``__tablename__`` and, on upsert and
            update, supplies the default ``keys``.

    Example::

        # Full replace
        target = IntoTable("staging.orders").replace()

        # Replace only the physical partitions present in the batch
        target = IntoTable("staging.orders").replace_partitions("year", "month")

        # Replace the rows whose day appears in the batch
        target = IntoTable("staging.orders").replace_by("day")

        # Replace a date-range for backfill
        target = IntoTable("staging.orders").replace_where(
            col("date").between(params.start_date, params.end_date)
        )
    """

    __slots__ = ("_table", "_spec")

    def __init__(self, ref: TableDeclaration) -> None:
        self._table = DeclaredTable.from_declaration(ref)
        self._spec: _IntoTableSpec = self._build_spec(ReplaceSpec)

    def append(
        self,
        *,
        schema_mode: SchemaMode = SchemaMode.STRICT,
        streaming: bool = False,
    ) -> IntoTable:
        """Write mode: append rows to the target table.

        Args:
            schema_mode: Schema evolution strategy.  Defaults to
                         :attr:`~SchemaMode.STRICT`.
            streaming:   Kept on the :class:`AppendSpec`; an append does not
                         read it.

        Returns:
            New ``IntoTable`` with APPEND mode.
        """
        return self._with(AppendSpec, schema_mode=schema_mode, streaming=streaming)

    def replace(
        self,
        *,
        schema_mode: SchemaMode = SchemaMode.STRICT,
        streaming: bool = False,
        allow_empty: bool = True,
    ) -> IntoTable:
        """Write mode: full replace of the target table.

        Overwrites all data in the table.  Use :meth:`replace_partitions` for
        partition-scoped overwrite or :meth:`replace_where` for predicate-scoped.

        Args:
            schema_mode: Schema evolution strategy.  Use
                         :attr:`~SchemaMode.OVERWRITE` to replace the table
                         schema entirely alongside the data.
            streaming:   Kept on the :class:`ReplaceSpec`; a full replace
                         does not read it.
            allow_empty: When ``False``, a frame with no rows raises
                         :class:`~loom.etl.declarative.target.EmptyReplaceError` and the table
                         is neither replaced nor created.  Use it for a
                         table, such as a dimension, that an empty read must
                         never wipe.  Defaults to ``True``: an empty frame
                         replaces the table with an empty one.  A frame
                         whose rows cannot be counted before the write, such
                         as a streaming source, is refused with
                         :exc:`ValueError`.

        Returns:
            New ``IntoTable`` with REPLACE mode.

        Example::

            target = IntoTable("silver.dim_dealer").replace(allow_empty=False)
        """
        return self._with(
            ReplaceSpec,
            schema_mode=schema_mode,
            streaming=streaming,
            allow_empty=allow_empty,
        )

    def replace_partitions(
        self,
        *columns: str,
        values: Mapping[str, ParamExpr] | None = None,
        schema_mode: SchemaMode = SchemaMode.STRICT,
        streaming: bool = False,
    ) -> IntoTable:
        """Write mode: replace whole physical partitions of the target table.

        Takes one of two forms:

        * ``replace_partitions("year", "month")`` replaces every partition the
          batch holds: the writer collects the distinct values of *columns*
          from the frame and replaces the rows equal to one of them. A model
          target may leave the columns out to take its ``__partition_by__``.
        * ``replace_partitions(values={"year": params.run_date.year})``
          replaces every partition matching *values*: each value is resolved
          against the run params and the writer replaces the rows matching
          all of them, a null value matching the null partition. Naming only
          the year of a table partitioned by year and month replaces the
          whole year.

        Either way the table must be physically partitioned by every named
        column; the write refuses otherwise. A missing table is created
        partitioned by the model's ``__partition_by__``, else by the named
        columns.  To replace rows by the values of columns the
        table is not partitioned by, use :meth:`replace_by`.

        Args:
            *columns:    Partition columns whose batch values pick the
                         replaced partitions.
            values:      Partition column name →
                         :class:`~loom.etl.declarative.expr._params.ParamExpr`,
                         naming the replaced partitions.
            schema_mode: Schema evolution strategy.
            streaming:   When ``True`` the column form spools the frame and
                         writes it as a stream, bounding peak memory.

        Returns:
            New ``IntoTable`` with REPLACE_PARTITIONS mode.

        Raises:
            InvalidValue: If both *columns* and *values* are given, *values* is
                empty, or neither is given and no model declares
                ``__partition_by__``.
            InvalidType: If a value of *values* is not a params expression.

        Example::

            target = IntoTable("staging.orders").replace_partitions("year", "month")
            target = IntoTable("staging.orders").replace_partitions(
                values={"year": params.run_date.year, "month": params.run_date.month},
            )
        """
        if values is None:
            columns = columns or self._table.partition_columns
            if not columns:
                raise InvalidValue(
                    "replace_partitions: no partition columns. Name them, pass "
                    "values={column: param}, or declare __partition_by__ on the model."
                )
            return self._with(
                ReplaceBySpec,
                columns=columns,
                partitioned=True,
                schema_mode=schema_mode,
                streaming=streaming,
            )
        if values and not columns:
            literals = [name for name, value in values.items() if not isinstance(value, ParamExpr)]
            if literals:
                raise InvalidType(
                    f"replace_partitions: values must be params expressions such as "
                    f"params.run_date.year; {literals} are not."
                )
            return self._with(
                ReplacePartitionValuesSpec,
                values=tuple(values.items()),
                schema_mode=schema_mode,
                streaming=streaming,
            )
        raise InvalidValue(
            "replace_partitions: pass either partition column names or a non-empty "
            "values={column: param}, exactly one of the two."
        )

    def replace_by(
        self,
        *columns: str,
        schema_mode: SchemaMode = SchemaMode.STRICT,
        streaming: bool = False,
    ) -> IntoTable:
        """Write mode: replace the rows whose values of *columns* appear in the batch.

        The writer collects the distinct values of *columns* from the frame
        and replaces the rows equal to one of them; the table need not be
        partitioned by *columns*, and a missing table is created with the
        partitions of its model, if any.  This is the natural write mode for a table built
        slice by slice (a fact keyed by day): the run recomputes its slices
        whole and substitutes exactly those rows, idempotently.

        Args:
            *columns:    Column names whose frame values pick the replaced rows.
            schema_mode: Schema evolution strategy.
            streaming:   When ``True`` the writer spools the frame and writes
                         it as a stream, bounding peak memory.

        Returns:
            New ``IntoTable`` with REPLACE_BY mode.

        Raises:
            InvalidValue: If no column names are provided.

        Example::

            target = IntoTable("mart.fact_daily_orders").replace_by("day")
        """
        if not columns:
            raise InvalidValue("replace_by: at least one column name is required.")
        return self._with(
            ReplaceBySpec,
            columns=columns,
            schema_mode=schema_mode,
            streaming=streaming,
        )

    def replace_where(
        self,
        predicate: ExprNode,
        *,
        schema_mode: SchemaMode = SchemaMode.STRICT,
        streaming: bool = False,
    ) -> IntoTable:
        """Write mode: replace rows matching an explicit predicate.

        The predicate is resolved against the run params and only the rows it
        matches are overwritten.

        Typical use case: backfill / reprocessing a date range.

        Args:
            predicate:   Predicate built with the :func:`~loom.etl.declarative.expr.col` /
                         :data:`~loom.etl.declarative.expr.params` DSL.
            schema_mode: Schema evolution strategy.

        Returns:
            New ``IntoTable`` with REPLACE_WHERE mode.

        Example::

            target = IntoTable("staging.orders").replace_where(
                col("date").between(params.start_date, params.end_date)
            )
        """
        return self._with(
            ReplaceWhereSpec,
            replace_predicate=predicate,
            schema_mode=schema_mode,
            streaming=streaming,
        )

    def upsert(
        self,
        *,
        keys: tuple[str, ...] | None = None,
        partitions: tuple[str, ...] = (),
        never_update: tuple[str, ...] = (),
        update_only: tuple[str, ...] = (),
        schema_mode: SchemaMode = SchemaMode.STRICT,
        delete_flag: str | None = None,
    ) -> IntoTable:
        """Write mode: merge rows using the given key columns (UPSERT / MERGE).

        On first write the table is created from the frame.  Subsequent writes
        issue a Delta MERGE: matched rows are updated, unmatched rows are
        inserted.

        Declaring ``partitions`` is strongly recommended for large tables —
        it allows Delta to prune files at the log level before evaluating the
        join condition.  Without it, every MERGE forces a full table scan.

        ``delete_flag`` names an optional boolean column of the source frame.
        Rows where that column is true delete the matched target row and are
        not inserted when they match nothing.  A false or null value keeps the
        normal update or insert; null is read as false (``coalesce(flag, false)``).
        The column is removed before schema alignment, including
        :attr:`~SchemaMode.STRICT`, so it is never written to the target and
        never appears in the update or insert maps.  It must exist on the
        source frame, be boolean, must not be a key, a partition column, or
        listed in ``never_update`` or ``update_only``, and must not name a column of the
        target table.  On first write the table is created from the rows whose
        flag is false or null, so a batch where every row is flagged creates
        an empty table.  Each key may appear once in the source: a key carried
        by a flagged row and an unflagged row in the same batch fails the
        MERGE.  A writer that cannot apply it raises
        :class:`UnsupportedUpsertDeleteFlagError`.

        A column of the table that the source lacks keeps its value on the
        matched rows and is null, or its default in Postgres, on the inserted ones.
        In Postgres a model's ``server_onupdate=NOW`` column is still set when a row
        changes, unless ``never_update`` names it.

        With :attr:`~SchemaMode.EVOLVE` the MERGE does not add new source
        columns to an existing table, with or without ``delete_flag``.

        Args:
            keys:           Columns that uniquely identify a row.  Used in the
                            MERGE ``ON`` join condition.  A model target
                            defaults to the model's business key, else its
                            primary key; a string target requires it.
            partitions:     Partition columns to include in the MERGE ``ON``
                            predicate and for Delta log pruning.  Must be a
                            subset of the frame columns.
            never_update:   Columns never updated on match.  Keys and
                            partition columns are never updated either.
                            Mutually exclusive with *update_only*.
            update_only:    The only columns updated on match.  Keys and
                            partition columns are never updated even if
                            listed here.  Mutually exclusive with
                            *never_update*.
            schema_mode:    Schema evolution strategy.  Defaults to
                            :attr:`~SchemaMode.STRICT`.
            delete_flag:    Boolean source column that deletes matched rows
                            when true and skips unmatched rows.  ``None``
                            leaves the MERGE as update-plus-insert.  Null
                            values in the column are false.

        Returns:
            New ``IntoTable`` with UPSERT mode.

        Raises:
            UpsertDeleteFlagError: If ``delete_flag`` is empty or blank.

        Example::

            target = IntoTable("events.orders").upsert(
                keys=("order_id",),
                partitions=("year", "month"),
                never_update=("created_at",),
                delete_flag="_deleted",
            )
        """
        if delete_flag is not None and not delete_flag.strip():
            raise UpsertDeleteFlagError(delete_flag, "must name a source column")
        return self._with(
            UpsertSpec,
            declared_keys=keys,
            partitions=partitions,
            never_update=never_update,
            update_only=update_only,
            schema_mode=schema_mode,
            delete_flag=delete_flag,
        )

    def update(
        self,
        *,
        keys: tuple[str, ...] | None = None,
        partitions: tuple[str, ...] = (),
        never_update: tuple[str, ...] = (),
        update_only: tuple[str, ...] = (),
        schema_mode: SchemaMode = SchemaMode.STRICT,
    ) -> IntoTable:
        """Write mode: update matching rows only (matched-only MERGE).

        The insert-less sibling of :meth:`upsert`: rows whose keys match are
        updated; source rows without a match are IGNORED — nothing is ever
        inserted.  Use it when an insert would be a bug, e.g. repairing
        columns of an existing table.  Because it never inserts, the target
        table must already exist — the first-write creation path of
        :meth:`upsert` does not apply and a missing table is a write error.

        Declaring ``partitions`` is strongly recommended for large tables —
        it allows Delta to prune files at the log level before evaluating the
        join condition.  Without it, every MERGE forces a full table scan.

        Args:
            keys:           Columns that uniquely identify a row.  Used in the
                            MERGE ``ON`` join condition.  A model target
                            defaults to the model's business key, else its
                            primary key; a string target requires it.
            partitions:     Partition columns to include in the MERGE ``ON``
                            predicate and for Delta log pruning.  Must be a
                            subset of the frame columns.
            never_update:   Columns never updated on match.  Keys and
                            partition columns are never updated either.
                            Mutually exclusive with *update_only*.
            update_only:    The only columns updated on match.  Keys and
                            partition columns are never updated even if
                            listed here.  Mutually exclusive with
                            *never_update*.
            schema_mode:    Schema evolution strategy.  Defaults to
                            :attr:`~SchemaMode.STRICT`.

        Returns:
            New ``IntoTable`` with UPDATE mode.

        Example::

            # Repair one column of an existing fact — never add rows
            target = IntoTable("mg.fact_orders").update(
                keys=("order_id",),
                partitions=("year", "month"),
                update_only=("family_id",),
            )
        """
        return self._with(
            UpdateSpec,
            declared_keys=keys,
            partitions=partitions,
            never_update=never_update,
            update_only=update_only,
            schema_mode=schema_mode,
        )

    def _build_spec(self, spec_type: type[_IntoTableSpec], **fields: Any) -> _IntoTableSpec:
        return spec_type(table_ref=self._table.ref, model=self._table.model, **fields)

    def _with(self, spec_type: type[_IntoTableSpec], **fields: Any) -> IntoTable:
        new = _clone_slots(self, IntoTable, IntoTable.__slots__)
        object.__setattr__(new, "_spec", self._build_spec(spec_type, **fields))
        return new

    def _to_spec(self) -> _IntoTableSpec:
        return self._spec

    def __repr__(self) -> str:
        return f"IntoTable({self._table.ref.ref!r}, mode={self._spec.method!r})"


class IntoFile:
    """Declare a file as the ETL step target (CSV, JSON, XLSX, Parquet).

    The ``path`` supports ``{field_name}`` template placeholders resolved
    from params at runtime.

    Args:
        path:   File path or template, e.g. ``"s3://exports/orders_{run_date}.csv"``.
        format: :class:`~loom.etl.declarative.Format` of the output file.

    Example::

        target = IntoFile("s3://exports/summary_{run_date}.xlsx", format=Format.XLSX)
    """

    __slots__ = ("_path", "_format", "_is_alias", "_write_options")

    def __init__(self, path: str, *, format: Format) -> None:
        self._path = path
        self._format = format
        self._is_alias = False
        self._write_options: WriteOptions | None = None

    @classmethod
    def from_alias(cls, name: str, *, format: Format) -> IntoFile:
        """Declare a file target by logical alias resolved from storage config.

        The physical URI is looked up in ``storage.files`` at runtime via the
        injected :class:`~loom.etl.storage.FileLocator`.  Use this form when
        the path is environment-specific and should not be hard-coded in the
        pipeline.

        Args:
            name:   Logical file alias matching a ``storage.files[].name``
                    entry in the config YAML.
            format: :class:`~loom.etl.declarative.Format` of the output file.

        Returns:
            New ``IntoFile`` backed by a logical alias.

        Example::

            target = IntoFile.from_alias("exports_daily", format=Format.PARQUET)
        """
        instance = cls.__new__(cls)
        instance._path = name
        instance._format = format
        instance._is_alias = True
        instance._write_options = None
        return instance

    def with_options(self, options: WriteOptions) -> IntoFile:
        """Return a new ``IntoFile`` with format-specific write options.

        Args:
            options: Format-specific write options — use
                     :class:`~loom.etl.declarative.CsvWriteOptions` or
                     :class:`~loom.etl.declarative.ParquetWriteOptions`.

        Returns:
            New ``IntoFile`` with the options applied at write time.

        Example::

            target = IntoFile("s3://exports/report.csv", format=Format.CSV)
                .with_options(CsvWriteOptions(separator=";"))
        """
        new = _clone_slots(self, IntoFile, IntoFile.__slots__)
        object.__setattr__(new, "_write_options", options)
        return new

    def _to_spec(self) -> Any:
        return FileSpec(
            path=self._path,
            format=self._format,
            is_alias=self._is_alias,
            write_options=self._write_options,
        )

    def __repr__(self) -> str:
        return f"IntoFile({self._path!r}, format={self._format!r})"


class IntoTemp:
    """Declare an intermediate result that bypasses Delta and lives in tmp storage.

    The physical format is chosen automatically by
    :class:`~loom.etl.temp.TempStore` based on the DataFrame
    type returned by ``execute()``:

    * **Polars** — Arrow IPC via ``sink_ipc()`` (streaming write, no collect)
      and ``scan_ipc()`` (lazy, memory-mapped read with predicate pushdown).
    * **Spark** — Parquet directory via ``df.write.parquet()`` and
      ``spark.read.parquet()``.  Cuts the lineage DAG; Photon-optimised.

    Use :class:`~loom.etl.declarative.source.FromTemp` in a downstream step to consume the result.

    Args:
        name:   Logical name identifying this intermediate.  By default the
                name must be unique across the pipeline — the compiler raises
                if two steps write to the same name.  Upper case and the blanks
                around it are ignored: ``"Sales"`` and ``"sales"`` are one name.
        scope:  Lifetime scope.  Defaults to :attr:`~loom.etl.temp.TempScope.ATTEMPT`.
        is_fan_in: When ``True``, multiple steps may write to this name; their
                   outputs are concatenated and exposed as one logical
                   intermediate.  All writers for a given name must agree on
                   the same ``is_fan_in`` value — mixing ``True`` and
                   ``False`` is a compile-time error.  The reader gets every
                   column of every writer, null where a writer lacks it; one
                   column with different types is an error.  A step that runs
                   again replaces its own rows.

    Raises:
        InvalidValue: When *name* has anything but ASCII letters, digits, ``-``, ``_``
            and ``.``, or starts with ``.``: it could open another intermediate.

    Example::

        # strict — only one step may write "normalized_orders"
        target = IntoTemp("normalized_orders")

        # fan-in — multiple partition steps write to the same intermediate
        target = IntoTemp("order_parts", is_fan_in=True)
    """

    __slots__ = ("_is_fan_in", "_name", "_scope")

    def __init__(
        self,
        name: str,
        *,
        scope: TempScope = TempScope.ATTEMPT,
        is_fan_in: bool = False,
    ) -> None:
        self._name = TempName(name)
        self._scope = scope
        self._is_fan_in = is_fan_in

    def _to_spec(self) -> Any:
        if self._is_fan_in:
            return TempFanInSpec(temp_name=self._name, temp_scope=self._scope)
        return TempSpec(temp_name=self._name, temp_scope=self._scope)

    def __repr__(self) -> str:
        return f"IntoTemp({self._name!r}, scope={self._scope!r}, is_fan_in={self._is_fan_in!r})"
