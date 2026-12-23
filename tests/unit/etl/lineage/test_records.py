"""Tests for ETL lineage records and lookup helpers."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from loom.etl.lineage._records import (
    EventName,
    LineageRecord,
    PipelineRunRecord,
    ProcessRunRecord,
    RunStatus,
    StepRunRecord,
)


class TestLineageRecords:
    def test_record_to_row_excludes_event_and_stringifies_status(self) -> None:
        started_at = datetime(2024, 1, 1, tzinfo=UTC)

        pipeline = PipelineRunRecord(
            event=EventName.PIPELINE_END,
            run_id="run-1",
            attempt_id="attempt-1",
            run_key="orders-2024-01-01",
            attempt=2,
            pipeline="DailyPipeline",
            started_at=started_at,
            status=RunStatus.SUCCESS,
            duration_ms=12,
        )
        process = ProcessRunRecord(
            event=EventName.PROCESS_END,
            run_id="run-1",
            attempt_id="attempt-1",
            attempt=1,
            process_run_id="proc-1",
            process="Build",
            started_at=started_at,
            status=RunStatus.FAILED,
            duration_ms=7,
            error_type="RuntimeError",
            error_code="not_found",
        )
        step = StepRunRecord(
            event=EventName.STEP_END,
            run_id="run-1",
            attempt_id="attempt-1",
            run_key="orders-2024-01-01",
            attempt=1,
            step_run_id="step-1",
            step="Transform",
            started_at=started_at,
            status=RunStatus.SUCCESS,
            duration_ms=5,
            process_run_id="proc-1",
        )

        assert pipeline.to_row()["status"] == "success"
        assert process.to_row()["status"] == "failed"
        assert step.to_row()["status"] == "success"
        assert "event" not in pipeline.to_row()
        assert "event" not in process.to_row()
        assert "event" not in step.to_row()

    @pytest.mark.parametrize(
        "record_type,expected",
        [
            (PipelineRunRecord, "pipeline_runs"),
            (ProcessRunRecord, "process_runs"),
            (StepRunRecord, "step_runs"),
        ],
    )
    def test_each_record_names_its_table(
        self,
        record_type: type[LineageRecord],
        expected: str,
    ) -> None:
        assert record_type.table == expected
