"""The Delta MERGE clauses and partition predicates the Polars and Spark writers share.

No I/O and no backend dependency.

Pre-filter strategy
-------------------
Without a partition pre-filter the MERGE engine must scan the entire target
table to evaluate the join condition.  By prepending a literal partition
pre-filter we give Delta the information it needs to prune files at the log
level before the join runs::

    ((t.year=2023 AND t.month=1) OR (t.year=2024 AND t.month=3))
    AND (t.id = s.id AND t.year = s.year AND t.month = s.month)

The partition combos are collected from the source frame *before* the MERGE
call (Polars: ``df.unique(subset=…).to_dicts()``; Spark:
``df.select(…).distinct().collect()``).  Partition columns always have low
cardinality so the collect is cheap.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any

from loom.etl.declarative.target import MergeSpec
from loom.etl.engines._predicate import sql_literal
from loom.etl.event import EtlEvent, EtlKey

_log = logging.getLogger(__name__)

TARGET_ALIAS = "t"


SOURCE_ALIAS = "s"
_SQL_AND = " AND "


@dataclass(frozen=True)
class MergePlan:
    """The clauses of one Delta MERGE, shared by the Polars and Spark writers.

    The three action predicates are ``None`` when the spec has no
    ``delete_flag``. A null flag is false: the delete predicate is
    ``coalesce(s.flag, false)`` and the update and insert predicates are its
    negation.
    """

    predicate: str
    update_set: dict[str, str]
    insert_values: dict[str, str]
    matched_delete_predicate: str | None = None
    matched_update_predicate: str | None = None
    not_matched_insert_predicate: str | None = None

    @classmethod
    def of(
        cls, spec: MergeSpec, combos: list[dict[str, Any]], df_columns: tuple[str, ...]
    ) -> MergePlan:
        """The MERGE of *spec* for a frame of *df_columns* holding the partition *combos*.

        Args:
            spec: The upsert or update spec.
            combos: The distinct partition values of the frame; empty without partitions.
            df_columns: The columns of the source frame, in order.
        """
        columns = spec.written_columns(df_columns)
        predicate = cls._predicate(spec, combos)
        update_set = {column: f"{SOURCE_ALIAS}.{column}" for column in spec.update_columns(columns)}
        insert_values = {column: f"{SOURCE_ALIAS}.{column}" for column in columns}
        if spec.delete_flag is None:
            return cls(predicate, update_set, insert_values)
        delete = f"coalesce({SOURCE_ALIAS}.{spec.delete_flag}, false)"
        keep = f"NOT {delete}"
        return cls(predicate, update_set, insert_values, delete, keep, keep)

    @staticmethod
    def _predicate(spec: MergeSpec, combos: list[dict[str, Any]]) -> str:
        join = _SQL_AND.join(
            f"{TARGET_ALIAS}.{column} = {SOURCE_ALIAS}.{column}"
            for column in (*spec.keys, *spec.partition_cols)
        )
        if not combos or not spec.partition_cols:
            return join
        return (
            f"({partition_predicate(combos, spec.partition_cols, alias=TARGET_ALIAS)}) AND ({join})"
        )


def _warn_no_partition_cols(table_ref: str) -> None:
    """Emit a WARNING when no partition columns are declared on a MERGE write.

    Without partition columns the MERGE predicate cannot prune Delta log files,
    forcing a full table scan.  For large tables this can be very expensive.

    Args:
        table_ref: Logical table reference string (for the log message).
    """
    _log.warning(EtlEvent.MERGE_PARTITIONS_UNDECLARED, extra={EtlKey.TABLE: table_ref})


def _log_partition_combos(
    combos: list[dict[str, Any]],
    table_ref: str,
) -> None:
    """Log the number of distinct partition combinations that will be merged.

    Args:
        combos:    List of partition combination dicts collected from the frame.
        table_ref: Logical table reference string.
    """
    _log.debug(
        EtlEvent.MERGE_PARTITIONS_FOUND,
        extra={EtlKey.TABLE: table_ref, EtlKey.PARTITIONS: len(combos)},
    )


def partition_predicate(
    rows: Iterable[Mapping[str, Any]],
    partition_cols: tuple[str, ...],
    *,
    alias: str = "",
) -> str:
    """Build a partition SQL predicate from distinct partition rows.

    Used for both ``replaceWhere`` (no alias) and MERGE ON pre-filters
    (aliased, e.g. ``t.year = 2024``).

    Backend-agnostic: callers extract the distinct rows from their DataFrame
    and pass them as an ``Iterable[Mapping[str, Any]]``.

    Args:
        rows:           Distinct partition-column rows (each a mapping of
                        column name → value).
        partition_cols: Ordered partition column names.
        alias:          Optional table alias prepended to column references
                        (e.g. ``"t"`` → ``t.year = 2024``).  Defaults to no
                        prefix (plain ``year = 2024``).

    Returns:
        SQL predicate string, e.g.
        ``(year = 2024 AND month = 1) OR (year = 2024 AND month = 2)``.
    """
    prefix = f"{alias}." if alias else ""
    clauses = [
        _SQL_AND.join(f"{prefix}{col} = {sql_literal(row[col])}" for col in partition_cols)
        for row in rows
    ]
    return " OR ".join(f"({c})" for c in clauses)
