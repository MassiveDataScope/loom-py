"""Tests for the ETL lineage observer."""

from __future__ import annotations

from typing import Any

from loom.core.errors import NotFound
from loom.core.observability.event import EventKind, LifecycleEvent, LifecycleStatus, Scope
from loom.core.observability.observability import Observability
from loom.etl.compiler import ETLCompiler
from loom.etl.executor import ETLExecutor
from loom.etl.lineage._observer import LineageObserver
from loom.etl.lineage._records import (
    EventName,
    LineageRecord,
    PipelineRunRecord,
    ProcessRunRecord,
    RunStatus,
    StepRunRecord,
)
from loom.etl.pipeline import ETLPipeline, ETLProcess
from loom.etl.runner import ETLRunner, RunAttempt
from loom.etl.testing import InMemorySourceReader, InMemoryTargetWriter
from loom.testing import make
from tests.unit.etl.doubles import (
    OrdersStagingAStep,
    OrdersStagingBStep,
    OrdersStagingCStep,
    RunDateIgnoredParams,
)


class _CaptureStore:
    def __init__(self) -> None:
        self.records: list[LineageRecord] = []

    def write_record(self, record: LineageRecord) -> None:
        self.records.append(record)


class _Staging(ETLProcess[RunDateIgnoredParams]):
    steps = [OrdersStagingAStep]


class _ParallelStaging(ETLProcess[RunDateIgnoredParams]):
    steps = [[OrdersStagingBStep, OrdersStagingCStep]]


class _Daily(ETLPipeline[RunDateIgnoredParams]):
    processes = [_Staging]


class _DailyParallel(ETLPipeline[RunDateIgnoredParams]):
    processes = [[_Staging, _ParallelStaging]]


class TestLineageOfAnAttempt:
    @staticmethod
    def _run(
        pipeline: type[ETLPipeline[RunDateIgnoredParams]], *attempts: RunAttempt
    ) -> _CaptureStore:
        store = _CaptureStore()
        executor = ETLExecutor(
            InMemorySourceReader({"orders": object()}),
            InMemoryTargetWriter(),
            observability=Observability([LineageObserver(store)]),
        )
        for attempt in attempts:
            executor.run_pipeline(
                ETLCompiler().compile(pipeline), make(RunDateIgnoredParams), attempt
            )
        return store

    def test_each_attempt_of_a_run_writes_one_pipeline_record(self) -> None:
        first = RunAttempt.first()
        second = first.next_attempt()

        store = self._run(_Daily, first, second)

        assert [
            (record.run_id, record.attempt_id, record.attempt)
            for record in store.records
            if isinstance(record, PipelineRunRecord)
        ] == [(first.run_id, first.attempt_id, 1), (first.run_id, second.attempt_id, 2)]

    def test_a_run_without_an_attempt_opens_a_new_run_at_its_first_attempt(self) -> None:
        store = _CaptureStore()
        runner = ETLRunner(
            InMemorySourceReader({"orders": object()}),
            InMemoryTargetWriter(),
            observability=Observability([LineageObserver(store)]),
        )

        for _ in range(2):
            runner.run(_Daily, make(RunDateIgnoredParams))

        assert {record.attempt for record in store.records} == {1}
        assert len({record.run_id for record in store.records}) == 2

    def test_a_step_names_its_own_process_when_processes_run_in_parallel(self) -> None:
        store = self._run(_DailyParallel, RunAttempt.first())

        processes = {
            record.process_run_id: record.process
            for record in store.records
            if isinstance(record, ProcessRunRecord)
        }
        assert {
            record.step: processes[record.process_run_id]
            for record in store.records
            if isinstance(record, StepRunRecord)
        } == {
            "OrdersStagingAStep": "_Staging",
            "OrdersStagingBStep": "_ParallelStaging",
            "OrdersStagingCStep": "_ParallelStaging",
        }

    def test_every_record_names_the_attempt_that_wrote_it(self) -> None:
        attempt = RunAttempt.first(run_key="orders-2024-01-01").next_attempt()

        store = self._run(_Daily, attempt)

        assert [type(record) for record in store.records] == [
            StepRunRecord,
            ProcessRunRecord,
            PipelineRunRecord,
        ]
        assert {
            (record.run_id, record.attempt_id, record.attempt, record.run_key)
            for record in store.records
        } == {(attempt.run_id, attempt.attempt_id, 2, "orders-2024-01-01")}


class TestLineageObserver:
    def test_lineage_observer_writes_pipeline_record_on_end(self) -> None:
        store = _CaptureStore()
        observer = LineageObserver(store)

        observer.on_event(
            LifecycleEvent.start(
                scope=Scope.PIPELINE,
                name="DailyPipeline",
                id="run-1",
                meta={"run_id": "run-1", "attempt": 2},
            )
        )
        observer.on_event(
            LifecycleEvent.end(
                scope=Scope.PIPELINE,
                name="DailyPipeline",
                id="run-1",
                duration_ms=12.0,
                status=LifecycleStatus.SUCCESS,
                meta={"run_id": "run-1", "attempt": 2},
            )
        )

        assert len(store.records) == 1
        [record] = store.records
        assert isinstance(record, PipelineRunRecord)
        assert record.event is EventName.PIPELINE_END
        assert record.run_id == "run-1"
        assert record.attempt == 2
        assert record.status is RunStatus.SUCCESS
        assert record.duration_ms == 12

    def test_lineage_observer_writes_step_error_details_on_failure(self) -> None:
        store = _CaptureStore()
        observer = LineageObserver(store)

        observer.on_event(
            LifecycleEvent.start(
                scope=Scope.STEP,
                name="BuildOrders",
                id="step-1",
                meta={"run_id": "run-1", "attempt": 1, "process_run_id": "proc-1"},
            )
        )
        observer.on_event(
            LifecycleEvent.exception(
                scope=Scope.STEP,
                name="BuildOrders",
                id="step-1",
                duration_ms=7.5,
                error=RuntimeError(),
                meta={"run_id": "run-1", "attempt": 1, "process_run_id": "proc-1"},
            )
        )

        assert len(store.records) == 1
        [record] = store.records
        assert isinstance(record, StepRunRecord)
        assert record.event is EventName.STEP_END
        assert record.step == "BuildOrders"
        assert record.process_run_id == "proc-1"
        assert record.status is RunStatus.FAILED
        assert record.error_type == "RuntimeError"
        assert record.error_code is None

    def test_lineage_observer_handles_process_record_and_defaults(self) -> None:
        store = _CaptureStore()
        observer = LineageObserver(store)

        observer.on_event(
            LifecycleEvent.start(
                scope=Scope.PROCESS,
                name="BuildCatalog",
                id="proc-1",
                meta={"run_id": "run-1"},
            )
        )
        observer.on_event(
            LifecycleEvent.exception(
                scope=Scope.PROCESS,
                name="BuildCatalog",
                id="proc-1",
                error=NotFound("Order", id=1),
                meta={"run_id": "run-1"},
            )
        )

        assert len(store.records) == 1
        [record] = store.records
        assert isinstance(record, ProcessRunRecord)
        assert record.event is EventName.PROCESS_END
        assert record.run_id == "run-1"
        assert record.attempt == 1
        assert record.status is RunStatus.FAILED
        assert record.error_type == "loom.core.errors.domain.NotFound"
        assert record.error_code == "not_found"

    def test_lineage_observer_handles_step_success_and_ignores_unknown_scope(self) -> None:
        store = _CaptureStore()
        observer = LineageObserver(store)

        observer.on_event(
            LifecycleEvent.start(
                scope=Scope.STEP,
                name="Transform",
                id="step-1",
                meta={"run_id": "run-1", "process_run_id": "proc-1"},
            )
        )
        observer.on_event(
            LifecycleEvent.end(
                scope=Scope.STEP,
                name="Transform",
                id="step-1",
                duration_ms=2.0,
                status=LifecycleStatus.SUCCESS,
                meta={"run_id": "run-1", "process_run_id": "proc-1"},
            )
        )
        observer.on_event(
            LifecycleEvent(
                scope=Scope.USE_CASE,
                name="ignored",
                kind=EventKind.START,
            )
        )

        assert len(store.records) == 1
        [record] = store.records
        assert isinstance(record, StepRunRecord)
        assert record.event is EventName.STEP_END
        assert record.process_run_id == "proc-1"
        assert record.status is RunStatus.SUCCESS
        assert record.duration_ms == 2

    def test_metadata_of_another_type_is_not_stored(self) -> None:
        """A span is open to any caller, and the lineage columns are typed."""
        store = _CaptureStore()
        observer = LineageObserver(store)
        span: dict[str, Any] = {"scope": Scope.PIPELINE, "name": "DailyPipeline", "id": "span-1"}

        observer.on_event(
            LifecycleEvent.start(**span, meta={"run_id": 7, "attempt": "2", "run_key": 7})
        )
        observer.on_event(
            LifecycleEvent.end(**span, duration_ms=1.0, status=LifecycleStatus.SUCCESS)
        )

        [record] = store.records
        assert (record.run_id, record.attempt, record.run_key) == ("span-1", 1, None)

    def test_lineage_observer_ignores_terminal_events_without_start(self) -> None:
        store = _CaptureStore()
        observer = LineageObserver(store)

        observer.on_event(
            LifecycleEvent.end(
                scope=Scope.PIPELINE,
                name="DailyPipeline",
                id="missing",
                duration_ms=1.0,
                status=LifecycleStatus.SUCCESS,
            )
        )

        assert store.records == []
