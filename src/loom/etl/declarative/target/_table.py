"""TABLE target variant specs — one frozen dataclass per write semantic.

All variants carry exactly the fields required for their write mode.
Format is always ``Format.DELTA`` — implicit, not stored.

Internal module — import from :mod:`loom.etl.declarative.target`.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any, ClassVar

from loom.core.errors import InvalidValue
from loom.core.expr.nodes import (
    ExprNode,
)
from loom.core.model.introspection import ModelConstraints, ModelKeys
from loom.core.schema import SchemaMode
from loom.etl.declarative._declared_table import ModelBoundSpec
from loom.etl.declarative.expr._params import ParamExpr
from loom.etl.declarative.expr._predicate_dialect import PredicateRefs


@dataclass(frozen=True)
class TableTargetSpec(ModelBoundSpec):
    """What every table target spec shares: the partition columns of its write."""

    @property
    def physical_partitions(self) -> tuple[str, ...]:
        """The columns this write requires the stored table to be partitioned by."""
        return ()

    @property
    def named_partitions(self) -> tuple[str, ...]:
        """The partition columns this write names."""
        return self.physical_partitions

    @property
    def model_partitions(self) -> tuple[str, ...]:
        """The partition columns the model declares, ``()`` without a model."""
        return () if self.model is None else ModelConstraints(self.model).partition_columns()

    @property
    def created_partitions(self) -> tuple[str, ...]:
        """The columns a missing table is partitioned by: the model's, else the named ones."""
        return self.model_partitions or self.named_partitions


@dataclass(frozen=True)
class AppendSpec(TableTargetSpec):
    """Append rows to an existing Delta table.

    Args:
        table_ref:   Logical table reference.
        schema_mode: Schema evolution strategy.  Defaults to ``STRICT``.
        streaming:   Set by ``append(streaming=...)``; an append does not
                     read it.

    Attributes:
        method: The ``IntoTable`` method that declares this spec.
    """

    method: ClassVar[str] = "append"
    schema_mode: SchemaMode = SchemaMode.STRICT
    streaming: bool = False


@dataclass(frozen=True)
class ReplaceSpec(TableTargetSpec):
    """Full overwrite of a Delta table.

    Args:
        table_ref:   Logical table reference.
        schema_mode: Schema evolution strategy.  ``OVERWRITE`` replaces the
                     table schema alongside the data.
        streaming:   Set by ``replace(streaming=...)``; a full replace does
                     not read it.
        allow_empty: When ``False`` the writer raises
                     :class:`~loom.etl.declarative.target.EmptyReplaceError` instead of
                     writing a frame with no rows.

    Attributes:
        method: The ``IntoTable`` method that declares this spec.
    """

    method: ClassVar[str] = "replace"
    schema_mode: SchemaMode = SchemaMode.STRICT
    streaming: bool = False
    allow_empty: bool = True


@dataclass(frozen=True)
class ReplaceBySpec(TableTargetSpec):
    """Overwrite the rows whose values of ``columns`` appear in the source frame.

    The writer collects the distinct combinations of ``columns`` from the
    frame and replaces the rows matching one of them, nulls included.

    Args:
        table_ref:   Logical table reference.
        columns:     Columns whose frame values pick the replaced rows.
        partitioned: Whether the table must be physically partitioned by
                     ``columns``. Without model partitions, a missing table
                     is created partitioned by them.
        schema_mode: Schema evolution strategy.
        streaming:   When ``True`` the writer spools the frame, takes the
                     distinct combinations from the spool and writes it as a
                     stream, bounding peak memory.
    """

    columns: tuple[str, ...]
    partitioned: bool = False
    schema_mode: SchemaMode = SchemaMode.STRICT
    streaming: bool = False

    @property
    def physical_partitions(self) -> tuple[str, ...]:
        """The columns the table must be physically partitioned by."""
        return self.columns if self.partitioned else ()

    @property
    def method(self) -> str:
        """The ``IntoTable`` method that declares this spec."""
        return "replace_partitions" if self.partitioned else "replace_by"

    @property
    def declared_columns(self) -> Mapping[str, tuple[str, ...]]:
        """The model columns this spec names, keyed by the name of their declaring method."""
        return {self.method: self.columns}


@dataclass(frozen=True)
class ReplacePartitionValuesSpec(TableTargetSpec):
    """Overwrite the physical partitions whose column values come from the run params.

    The writer resolves ``values`` against the run params and replaces the
    rows matching them, a null value matching a null partition.

    Args:
        table_ref:   Logical table reference.
        values:      Each partition column paired with the param expression
                     of its value.
        schema_mode: Schema evolution strategy.
        streaming:   Set by the declaring method; a partition-value replace
                     does not read it.

    Attributes:
        method: The ``IntoTable`` method that declares this spec.
    """

    method: ClassVar[str] = "replace_partitions"
    values: tuple[tuple[str, ParamExpr], ...]
    schema_mode: SchemaMode = SchemaMode.STRICT
    streaming: bool = False

    @property
    def physical_partitions(self) -> tuple[str, ...]:
        """The columns the table must be physically partitioned by: those ``values`` names."""
        return tuple(column for column, _ in self.values)

    @property
    def declared_columns(self) -> Mapping[str, tuple[str, ...]]:
        """The model columns this spec names, keyed by the name of their declaring method."""
        return {self.method: self.physical_partitions}

    @property
    def declared_params(self) -> tuple[ParamExpr, ...]:
        """The run parameters that supply the partition values."""
        return tuple(value for _, value in self.values if isinstance(value, ParamExpr))

    def partition_row(self, params: object) -> dict[str, Any]:
        """The partition this run replaces: each partition column with its resolved value.

        Args:
            params: The concrete params instance of the run.

        Returns:
            Each column of ``values`` mapped to the value its param expression names.
        """
        return {column: value.resolve(params) for column, value in self.values}


@dataclass(frozen=True)
class ReplaceWhereSpec(TableTargetSpec):
    """Overwrite the rows matching a predicate resolved against the run params.

    Args:
        table_ref:         Logical table reference.
        replace_predicate: Predicate node built with the col/params DSL.
        schema_mode:       Schema evolution strategy.
        streaming:         Set by ``replace_where(streaming=...)``; a
                           predicate replace does not read it.

    Attributes:
        method: The ``IntoTable`` method that declares this spec.
    """

    method: ClassVar[str] = "replace_where"
    replace_predicate: ExprNode
    schema_mode: SchemaMode = SchemaMode.STRICT
    streaming: bool = False

    @property
    def declared_columns(self) -> Mapping[str, tuple[str, ...]]:
        """The model columns this spec names, keyed by the name of their declaring method."""
        return {self.method: PredicateRefs((self.replace_predicate,)).columns}

    @property
    def declared_params(self) -> tuple[ParamExpr, ...]:
        """The run parameter references in the replace predicate."""
        return PredicateRefs((self.replace_predicate,)).params


@dataclass(frozen=True)
class MergeSpec(TableTargetSpec):
    """What every Delta MERGE spec shares: the keys it matches on and the columns it updates.

    Args:
        table_ref:      Logical table reference.
        declared_keys:  Columns that uniquely identify a row (MERGE ON); ``None``
                        follows the model's conflict key, ``()`` stays empty.
        partitions:     Partition columns added to the MERGE ON predicate
                        for file-level pruning.
        never_update:   Columns never updated on match.
                        Mutually exclusive with *update_only*.
        update_only:    The only columns updated on match.
                        Mutually exclusive with *never_update*.
        schema_mode:    Schema evolution strategy.

    Attributes:
        method: The ``Into`` method that declares this spec, as error messages name it.
        inserts_unmatched: Whether the MERGE inserts the source rows no target row matches.
        delete_flag: ``None`` unless the spec deletes matched rows.
    """

    method: ClassVar[str]
    inserts_unmatched: ClassVar[bool]
    declared_keys: tuple[str, ...] | None = None
    partitions: tuple[str, ...] = field(default_factory=tuple)
    never_update: tuple[str, ...] = field(default_factory=tuple)
    update_only: tuple[str, ...] = field(default_factory=tuple)
    schema_mode: SchemaMode = SchemaMode.STRICT
    delete_flag: str | None = field(default=None, init=False, repr=False)

    @property
    def named_partitions(self) -> tuple[str, ...]:
        """The partition columns this write names: ``partitions``."""
        return self.partitions

    @property
    def keys(self) -> tuple[str, ...]:
        """The merge keys: declared, else the model's the frame can supply, else ``()``."""
        if self.declared_keys is not None:
            return self.declared_keys
        return ModelKeys.of(self.model).frame_supplied if self.model is not None else ()

    @property
    def match_columns(self) -> frozenset[str]:
        """The keys and partition columns of the MERGE ON, never in ``UPDATE SET``."""
        return frozenset(self.keys) | frozenset(self.partitions)

    @property
    def declared_columns(self) -> Mapping[str, tuple[str, ...]]:
        """The model columns this spec names, by the argument that names them."""
        return {
            "keys": self.keys,
            "partitions": self.partitions,
            "never_update": self.never_update,
            "update_only": self.update_only,
        }

    @property
    def never_updated_keys(self) -> frozenset[str]:
        """The keys ``never_update`` also names."""
        return frozenset(self.never_update) & frozenset(self.keys)

    @property
    def delete_flag_conflict(self) -> str | None:
        """The option ``delete_flag`` also names, ``None`` when it is unset or usable.

        The option is ``keys``, ``partitions``, ``never_update`` or ``update_only``.
        """
        if self.delete_flag is None:
            return None
        return next(
            (role for role, names in self.declared_columns.items() if self.delete_flag in names),
            None,
        )

    @property
    def is_no_op(self) -> bool:
        """Whether the write can change no row whatever the source holds."""
        return False

    def written_columns(self, df_columns: tuple[str, ...]) -> tuple[str, ...]:
        """The columns of *df_columns* the MERGE writes: all but the delete flag."""
        return tuple(column for column in df_columns if column != self.delete_flag)

    def update_columns(self, df_columns: tuple[str, ...]) -> tuple[str, ...]:
        """The columns ``UPDATE SET`` writes on match, in order.

        Match columns and the delete flag are never updated; ``update_only`` keeps
        only its own columns, ``never_update`` drops its columns from the written
        columns.

        Raises:
            InvalidValue: ``update_only`` names a column that is not written.
        """
        match_columns = self.match_columns
        written = self.written_columns(df_columns)
        if self.update_only:
            unwritten = [column for column in self.update_only if column not in written]
            if unwritten:
                raise InvalidValue(
                    f"Table {self.table_ref.ref!r}: update_only names {', '.join(unwritten)}, "
                    "which the frame and the table do not both carry as a writable column"
                )
            return tuple(column for column in self.update_only if column not in match_columns)
        excluded = match_columns | frozenset(self.never_update)
        return tuple(column for column in written if column not in excluded)


@dataclass(frozen=True)
class UpsertSpec(MergeSpec):
    """Merge rows into a Delta table, updating matches and inserting the rest (UPSERT).

    Args:
        delete_flag: Optional boolean source column. Rows where it is true
                     delete the matched target row and are not inserted
                     when unmatched. A false or null value keeps the normal
                     update or insert; null is read as false. The column is
                     removed before schema alignment, so it is not written
                     and does not appear in the update or insert maps.
    """

    method: ClassVar[str] = "upsert"
    inserts_unmatched: ClassVar[bool] = True
    delete_flag: str | None = None


@dataclass(frozen=True)
class UpdateSpec(MergeSpec):
    """Merge rows into a Delta table updating matches only; unmatched source rows are ignored."""

    method: ClassVar[str] = "update"
    inserts_unmatched: ClassVar[bool] = False

    @property
    def is_no_op(self) -> bool:
        """Whether ``update_only`` names only match columns, so ``UPDATE SET`` writes nothing."""
        return bool(self.update_only) and frozenset(self.update_only) <= self.match_columns
