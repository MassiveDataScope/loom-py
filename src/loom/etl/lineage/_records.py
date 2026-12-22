"""ETL lineage records and lifecycle enums."""

from __future__ import annotations

import dataclasses
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Any, ClassVar, Final

from loom.etl.schema import ColumnSchema, DatetimeType, LoomDtype


class RunStatus(StrEnum):
    """Terminal status of a pipeline, process, or step run."""

    SUCCESS = "success"
    FAILED = "failed"


class EventName(StrEnum):
    """All lifecycle event names emitted by the ETL executor."""

    PIPELINE_START = "pipeline_start"
    PIPELINE_END = "pipeline_end"
    PROCESS_START = "process_start"
    PROCESS_END = "process_end"
    STEP_START = "step_start"
    STEP_END = "step_end"
    STEP_ERROR = "step_error"


class RecordField(StrEnum):
    """Field names for lineage records."""

    PIPELINE_RUNS = "pipeline_runs"
    PROCESS_RUNS = "process_runs"
    STEP_RUNS = "step_runs"
    EVENT = "event"
    RUN_ID = "run_id"
    ATTEMPT_ID = "attempt_id"
    ATTEMPT = "attempt"
    RUN_KEY = "run_key"
    STARTED_AT = "started_at"
    STATUS = "status"
    DURATION_MS = "duration_ms"
    ERROR_TYPE = "error_type"
    ERROR_CODE = "error_code"
    PIPELINE = "pipeline"
    PROCESS_RUN_ID = "process_run_id"
    PROCESS = "process"
    STEP_RUN_ID = "step_run_id"
    STEP = "step"


@dataclass(frozen=True)
class WriteContext:
    """Execution context passed to target writers to inject audit columns.

    Carries the minimal identifiers generated at step execution time so
    backend writers can stamp each written row without coupling to the
    executor internals.

    Args:
        run_id:         Pipeline-level run identifier, the same on every attempt.
        step:           Step class name.
        attempt:        Pipeline attempt number (≥ 1).
        process_run_id: Process-level run identifier, or ``None`` when the
                        step runs outside a process context.
    """

    run_id: str
    step: str
    attempt: int
    process_run_id: str | None = None


_RUN_COLUMNS: Final = (
    ColumnSchema("run_id", LoomDtype.UTF8, nullable=False),
    ColumnSchema("attempt_id", LoomDtype.UTF8, nullable=True),
    ColumnSchema("attempt", LoomDtype.INT64, nullable=False),
    ColumnSchema("run_key", LoomDtype.UTF8, nullable=True),
    ColumnSchema("started_at", DatetimeType("us", "UTC"), nullable=False),
    ColumnSchema("status", LoomDtype.UTF8, nullable=False),
    ColumnSchema("duration_ms", LoomDtype.INT64, nullable=False),
    ColumnSchema("error_type", LoomDtype.UTF8, nullable=True),
    ColumnSchema("error_code", LoomDtype.UTF8, nullable=True),
)


@dataclass(frozen=True, kw_only=True)
class LineageRecord:
    """What the record of a completed pipeline, process or step run has in common.

    Attributes:
        table: Name of the table that stores the records of the class.
        schema: Columns of that table, in the order of the fields.
    """

    table: ClassVar[str]
    schema: ClassVar[tuple[ColumnSchema, ...]]

    event: EventName
    run_id: str
    attempt_id: str
    attempt: int
    run_key: str | None = None
    started_at: datetime
    status: RunStatus
    duration_ms: int
    error_type: str | None = None
    error_code: str | None = None

    def to_row(self) -> dict[str, Any]:
        """Convert record into a storage row mapping."""
        row = dataclasses.asdict(self)
        del row["event"]
        row["status"] = str(self.status)
        return row


@dataclass(frozen=True, kw_only=True)
class PipelineRunRecord(LineageRecord):
    """Snapshot of a completed pipeline run."""

    table: ClassVar[str] = RecordField.PIPELINE_RUNS
    schema: ClassVar[tuple[ColumnSchema, ...]] = (
        *_RUN_COLUMNS,
        ColumnSchema("pipeline", LoomDtype.UTF8, nullable=False),
    )

    pipeline: str


@dataclass(frozen=True, kw_only=True)
class ProcessRunRecord(LineageRecord):
    """Snapshot of a completed process run."""

    table: ClassVar[str] = RecordField.PROCESS_RUNS
    schema: ClassVar[tuple[ColumnSchema, ...]] = (
        *_RUN_COLUMNS,
        ColumnSchema("process_run_id", LoomDtype.UTF8, nullable=False),
        ColumnSchema("process", LoomDtype.UTF8, nullable=False),
    )

    process_run_id: str
    process: str


@dataclass(frozen=True, kw_only=True)
class StepRunRecord(LineageRecord):
    """Snapshot of a completed step run."""

    table: ClassVar[str] = RecordField.STEP_RUNS
    schema: ClassVar[tuple[ColumnSchema, ...]] = (
        *_RUN_COLUMNS,
        ColumnSchema("step_run_id", LoomDtype.UTF8, nullable=False),
        ColumnSchema("step", LoomDtype.UTF8, nullable=False),
        ColumnSchema("process_run_id", LoomDtype.UTF8, nullable=True),
    )

    step_run_id: str
    step: str
    process_run_id: str | None = None


__all__ = [
    "EventName",
    "LineageRecord",
    "PipelineRunRecord",
    "ProcessRunRecord",
    "RecordField",
    "RunStatus",
    "StepRunRecord",
    "WriteContext",
]
