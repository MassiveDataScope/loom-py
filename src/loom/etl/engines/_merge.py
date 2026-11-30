"""The MERGE clauses both writers share, and the partition combinations they prune by.

With partition values, the MERGE ON predicate starts with a literal partition filter::

    ((t.year=2023 AND t.month=1) OR (t.year=2024 AND t.month=3))
    AND (t.id = s.id AND t.year = s.year AND t.month = s.month)
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from loom.etl.declarative.target import MergeSpec
from loom.etl.engines._predicate import partition_predicate
from loom.etl.event import EtlEvent, EtlKey

_log = logging.getLogger(__name__)

TARGET_ALIAS = "t"
SOURCE_ALIAS = "s"


@dataclass(frozen=True, slots=True)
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
    def from_spec(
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
        update_set = {
            column: f"{SOURCE_ALIAS}.{column}" for column in spec.update_columns(df_columns)
        }
        insert_values = {column: f"{SOURCE_ALIAS}.{column}" for column in columns}
        if spec.delete_flag is None:
            return cls(predicate, update_set, insert_values)
        delete = f"coalesce({SOURCE_ALIAS}.{spec.delete_flag}, false)"
        keep = f"NOT {delete}"
        return cls(predicate, update_set, insert_values, delete, keep, keep)

    @staticmethod
    def _predicate(spec: MergeSpec, combos: list[dict[str, Any]]) -> str:
        join = " AND ".join(
            f"{TARGET_ALIAS}.{column} = {SOURCE_ALIAS}.{column}"
            for column in (*spec.keys, *spec.partitions)
        )
        if not combos or not spec.partitions:
            return join
        return f"({partition_predicate(combos, spec.partitions, alias=TARGET_ALIAS)}) AND ({join})"


def merge_partition_combos(
    partitions: tuple[str, ...],
    table_ref: str,
    distinct_rows: Callable[[tuple[str, ...]], list[dict[str, Any]]],
) -> list[dict[str, Any]]:
    """The distinct values of *partitions* the MERGE source into *table_ref* holds.

    Without partitions it warns that the MERGE cannot prune and returns ``[]``
    without reading the source; otherwise it logs how many combinations it found.

    Args:
        partitions: The partition columns the MERGE declares.
        table_ref: The logical reference of the target table.
        distinct_rows: Reads the distinct rows of the given columns from the source.
    """
    if not partitions:
        _log.warning(EtlEvent.MERGE_PARTITIONS_UNDECLARED, extra={EtlKey.TABLE: table_ref})
        return []
    combos = distinct_rows(partitions)
    _log.debug(
        EtlEvent.MERGE_PARTITIONS_FOUND,
        extra={EtlKey.TABLE: table_ref, EtlKey.PARTITIONS: len(combos)},
    )
    return combos
