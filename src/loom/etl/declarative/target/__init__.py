"""ETL target declaration API — builders and compiled spec types.

Builders (user-facing):

* :class:`IntoTable`   — Delta table target
* :class:`IntoFile`    — file target (CSV, JSON, XLSX, Parquet)
* :class:`IntoTemp`    — intermediate store target
* :class:`IntoHistory` — SCD Type 2 history target
* :class:`SchemaMode`  — schema evolution strategy

Spec types (internal — compiler, executor, and backend writers):

TABLE targets (Delta Lake):

* :class:`AppendSpec`             — append rows
* :class:`ReplaceSpec`            — full table overwrite
* :class:`ReplaceBySpec`          — overwrite rows or partitions whose values are in the frame
* :class:`ReplacePartitionValuesSpec` — overwrite the one partition the run params name
* :class:`ReplaceWhereSpec`       — overwrite rows matching a static predicate
* :class:`MergeSpec`              — what upsert and update MERGE specs share
* :class:`UpsertSpec`             — MERGE with explicit merge keys
* :class:`UpdateSpec`             — matched-only MERGE (never inserts)
* :class:`HistorifySpec`          — SCD Type 2 merge with history tracking

Non-table targets:

* :class:`FileSpec`       — write to a file (CSV / JSON / Parquet / XLSX)
* :class:`TempSpec`       — write to intermediate store (single writer)
* :class:`TempFanInSpec`  — write to intermediate store (fan-in; multiple writers)

SCD2 support types:

* :class:`HistorifyInputMode`          — snapshot vs log input semantics
* :class:`DeletePolicy`                — action for absent keys in snapshot mode
* :class:`HistoryDateType`             — date vs timestamp boundary columns
* :class:`HistorifyRepairReport`       — re-weave operation report
* :class:`HistorifyKeyConflictError`   — duplicate entity state vectors
* :class:`HistorifyDateCollisionError` — same-date LOG mode collisions
* :class:`HistorifyDeleteMarkerError`  — LOG mode delete marker missing or not boolean
* :class:`HistorifyTemporalConflictError` — future-open records without re-weave

Write errors:

* :class:`EmptyReplaceError` — ``replace(allow_empty=False)`` received no rows
* :class:`UpsertDeleteFlagError` — ``upsert(delete_flag=...)`` column unusable
* :class:`UnsupportedUpsertDeleteFlagError` — writer cannot apply ``delete_flag``
"""

from loom.core.schema import SchemaMode
from loom.etl.declarative.target._clickhouse import IntoClickHouse
from loom.etl.declarative.target._client import ClientSpec, IntoClient
from loom.etl.declarative.target._errors import (
    EmptyReplaceError,
    UnsupportedUpsertDeleteFlagError,
    UpsertDeleteFlagError,
)
from loom.etl.declarative.target._file import FileSpec
from loom.etl.declarative.target._history import (
    DeletePolicy,
    HistorifyDateCollisionError,
    HistorifyDeleteMarkerError,
    HistorifyInputMode,
    HistorifyKeyConflictError,
    HistorifyRepairReport,
    HistorifySpec,
    HistorifyTemporalConflictError,
    HistoryDateType,
    IntoHistory,
)
from loom.etl.declarative.target._into import IntoFile, IntoTable, IntoTemp
from loom.etl.declarative.target._table import (
    AppendSpec,
    MergeSpec,
    ReplaceBySpec,
    ReplacePartitionValuesSpec,
    ReplaceSpec,
    ReplaceWhereSpec,
    UpdateSpec,
    UpsertSpec,
)
from loom.etl.declarative.target._temp import TempFanInSpec, TempSpec

TableSpec = (
    AppendSpec
    | ReplaceSpec
    | ReplaceBySpec
    | ReplacePartitionValuesSpec
    | ReplaceWhereSpec
    | UpsertSpec
    | UpdateSpec
    | HistorifySpec
)
"""Union of the specs that write a Delta table, each able to carry a model."""

TargetSpec = TableSpec | FileSpec | TempSpec | TempFanInSpec | ClientSpec
"""Union of all concrete target spec variants.

Used as the public type annotation for any value produced by ``_to_spec``
on any target builder (:class:`IntoTable`, :class:`IntoFile`,
:class:`IntoTemp`, :class:`IntoHistory`, :class:`IntoClient`).

.. note::
    :class:`ClientSpec` is included in this union because it is produced by
    :meth:`IntoClient._to_spec`, but it is **never** passed to
    :meth:`~loom.etl.ports.contracts.TargetWriter.write`.  The executor
    intercepts it before the write path and routes it to
    :class:`~loom.etl.ports.contracts.ClientCommandExecutor`.  Both
    :class:`~loom.etl.engines._write_policy.WritePolicy` and
    the ClickHouse writer reject it explicitly as a defensive guard.
"""

__all__ = [
    "TableSpec",
    "IntoTable",
    "IntoFile",
    "IntoTemp",
    "IntoHistory",
    "IntoClient",
    "IntoClickHouse",
    "SchemaMode",
    "TargetSpec",
    "ClientSpec",
    "AppendSpec",
    "ReplaceSpec",
    "ReplaceBySpec",
    "ReplacePartitionValuesSpec",
    "ReplaceWhereSpec",
    "MergeSpec",
    "UpsertSpec",
    "UpdateSpec",
    "HistorifySpec",
    "FileSpec",
    "TempSpec",
    "TempFanInSpec",
    "HistorifyInputMode",
    "DeletePolicy",
    "HistoryDateType",
    "HistorifyRepairReport",
    "HistorifyKeyConflictError",
    "HistorifyDateCollisionError",
    "HistorifyDeleteMarkerError",
    "HistorifyTemporalConflictError",
    "EmptyReplaceError",
    "UpsertDeleteFlagError",
    "UnsupportedUpsertDeleteFlagError",
]
