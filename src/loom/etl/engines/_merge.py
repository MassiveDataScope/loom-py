"""The MERGE clauses both writers share.

With partition values, the MERGE ON predicate starts with a literal partition filter, and
partition columns join null-safely so a null partition matches itself::

    ((t."year" = 2023 AND t."month" = 1) OR (t."year" = 2024 AND t."month" IS NULL))
    AND (t."id" = s."id" AND t."year" IS NOT DISTINCT FROM s."year"
         AND t."month" IS NOT DISTINCT FROM s."month")

Column names are quoted by the engine's dialect, in the predicates and in both action maps.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from loom.etl.declarative.expr._sql_dialect import SqlPredicateDialect
from loom.etl.declarative.target import MergeSpec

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
        cls,
        spec: MergeSpec,
        combos: list[dict[str, Any]],
        df_columns: tuple[str, ...],
        dialect: type[SqlPredicateDialect],
    ) -> MergePlan:
        """The MERGE of *spec* for a frame of *df_columns* holding the partition *combos*.

        Args:
            spec: The upsert or update spec.
            combos: The distinct partition values of the frame; empty without partitions.
            df_columns: The columns of the source frame, in order.
            dialect: The SQL dialect of the engine that runs the MERGE.
        """
        columns = spec.written_columns(df_columns)
        predicate = cls._predicate(spec, combos, dialect)
        update_set = {
            name: f"{SOURCE_ALIAS}.{name}"
            for name in map(dialect.quote_identifier, spec.update_columns(df_columns))
        }
        insert_values = {
            name: f"{SOURCE_ALIAS}.{name}" for name in map(dialect.quote_identifier, columns)
        }
        if spec.delete_flag is None:
            return cls(predicate, update_set, insert_values)
        delete = f"coalesce({SOURCE_ALIAS}.{dialect.quote_identifier(spec.delete_flag)}, false)"
        keep = f"NOT {delete}"
        return cls(predicate, update_set, insert_values, delete, keep, keep)

    @staticmethod
    def _predicate(
        spec: MergeSpec, combos: list[dict[str, Any]], dialect: type[SqlPredicateDialect]
    ) -> str:
        keys = (
            f"{TARGET_ALIAS}.{name} = {SOURCE_ALIAS}.{name}"
            for name in map(dialect.quote_identifier, spec.keys)
        )
        partitions = (
            f"{TARGET_ALIAS}.{name} IS NOT DISTINCT FROM {SOURCE_ALIAS}.{name}"
            for name in map(dialect.quote_identifier, spec.partitions)
        )
        join = " AND ".join((*keys, *partitions))
        if not combos or not spec.partitions:
            return join
        written = dialect.matching_rows(combos, spec.partitions, alias=TARGET_ALIAS)
        return f"({written}) AND ({join})"
