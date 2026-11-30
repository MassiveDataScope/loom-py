"""TABLE target variant specs — one frozen dataclass per write semantic.

All variants carry exactly the fields required for their write mode.
Format is always ``Format.DELTA`` — implicit, not stored.

Internal module — import from :mod:`loom.etl.declarative.target`.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import ClassVar

from loom.core.model.introspection import ModelKeys
from loom.core.schema import SchemaMode
from loom.etl.declarative._declared_table import ModelBoundSpec
from loom.etl.declarative.expr._predicate import PredicateNode
from loom.etl.declarative.expr._predicate_dialect import columns_in


@dataclass(frozen=True)
class AppendSpec(ModelBoundSpec):
    """Append rows to an existing Delta table.

    Args:
        table_ref:   Logical table reference.
        schema_mode: Schema evolution strategy.  Defaults to ``STRICT``.
        streaming:   When ``True`` requests a streaming Arrow write.  In
                     this release the Polars backend honours the flag
                     only for :class:`ReplaceBySpec`; other modes accept
                     the flag but still materialise the frame.
    """

    schema_mode: SchemaMode = SchemaMode.STRICT
    streaming: bool = False


@dataclass(frozen=True)
class ReplaceSpec(ModelBoundSpec):
    """Full overwrite of a Delta table.

    Args:
        table_ref:   Logical table reference.
        schema_mode: Schema evolution strategy.  ``OVERWRITE`` replaces the
                     table schema alongside the data.
        streaming:   Set by ``replace(streaming=...)``; no backend reads it
                     for a full replace.  The Polars backend collects the
                     frame with the streaming engine when the step sets
                     ``streaming = True``.
        allow_empty: When ``False`` the writer raises
                     :class:`~loom.etl.EmptyReplaceError` instead of
                     writing a frame with no rows.
    """

    schema_mode: SchemaMode = SchemaMode.STRICT
    streaming: bool = False
    allow_empty: bool = True


@dataclass(frozen=True)
class ReplaceBySpec(ModelBoundSpec):
    """Overwrite the rows whose values of ``columns`` appear in the source frame.

    The writer collects the distinct combinations of ``columns`` from the
    frame and builds the ``replaceWhere`` predicate at write time.  The
    table need not be partitioned by ``columns``.

    Args:
        table_ref:   Logical table reference.
        columns:     Columns whose frame values pick the replaced rows.
        schema_mode: Schema evolution strategy.
        streaming:   When ``True`` the Polars backend writes via an
                     Arrow ``RecordBatchReader`` and computes the
                     predicate via a cheap projection over the spool,
                     bounding peak memory.

    Attributes:
        method: The ``IntoTable`` method that declares this spec.
    """

    method: ClassVar[str] = "replace_by"
    columns: tuple[str, ...]
    schema_mode: SchemaMode = SchemaMode.STRICT
    streaming: bool = False

    @property
    def physical_partitions(self) -> tuple[str, ...]:
        """The columns the table must be physically partitioned by: none."""
        return ()

    @property
    def declared_columns(self) -> Mapping[str, tuple[str, ...]]:
        """The model columns this spec names, by the argument that names them."""
        return {self.method: self.columns}


@dataclass(frozen=True)
class ReplacePartitionsSpec(ReplaceBySpec):
    """Overwrite the physical partitions present in the source frame.

    A :class:`ReplaceBySpec` whose ``columns`` are partition columns: the
    writer refuses unless the table is physically partitioned by every one
    of them, and creates a missing table partitioned by them.
    """

    method: ClassVar[str] = "replace_partitions"

    @property
    def physical_partitions(self) -> tuple[str, ...]:
        """The columns the table must be physically partitioned by: ``columns``."""
        return self.columns


@dataclass(frozen=True)
class ReplaceWhereSpec(ModelBoundSpec):
    """Overwrite rows matching a static predicate (Delta ``replaceWhere``).

    The predicate is resolved from run params at write time and passed
    directly to delta-rs.

    Args:
        table_ref:         Logical table reference.
        replace_predicate: Predicate node built with the col/params DSL.
        partitions:        Columns the table must be physically partitioned
                           by, and a missing table is created partitioned
                           by; empty for a free predicate.
        schema_mode:       Schema evolution strategy.
        streaming:         When ``True`` requests a streaming Arrow write.
                           The Polars backend honours the flag only for
                           :class:`ReplaceBySpec`; other modes accept the
                           flag but still materialise the frame.
    """

    replace_predicate: PredicateNode
    partitions: tuple[str, ...] = ()
    schema_mode: SchemaMode = SchemaMode.STRICT
    streaming: bool = False

    @property
    def declared_columns(self) -> Mapping[str, tuple[str, ...]]:
        """The model columns this spec names, by the argument that names them."""
        return {"replace_where": columns_in(self.replace_predicate)}


@dataclass(frozen=True)
class MergeSpec(ModelBoundSpec):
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
        delete_flag: ``None`` unless the spec deletes matched rows.
    """

    method: ClassVar[str]
    declared_keys: tuple[str, ...] | None = None
    partitions: tuple[str, ...] = field(default_factory=tuple)
    never_update: tuple[str, ...] = field(default_factory=tuple)
    update_only: tuple[str, ...] = field(default_factory=tuple)
    schema_mode: SchemaMode = SchemaMode.STRICT
    delete_flag: str | None = field(default=None, init=False, repr=False)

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
        """
        match_columns = self.match_columns
        if self.update_only:
            return tuple(column for column in self.update_only if column not in match_columns)
        excluded = match_columns | frozenset(self.never_update)
        return tuple(
            column for column in self.written_columns(df_columns) if column not in excluded
        )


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
    delete_flag: str | None = None


@dataclass(frozen=True)
class UpdateSpec(MergeSpec):
    """Merge rows into a Delta table updating matches only; unmatched source rows are ignored."""

    method: ClassVar[str] = "update"

    @property
    def is_no_op(self) -> bool:
        """Whether ``update_only`` names only match columns, so ``UPDATE SET`` writes nothing."""
        return bool(self.update_only) and frozenset(self.update_only) <= self.match_columns
