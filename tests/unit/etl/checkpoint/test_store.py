"""Tests for IntoTemp, FromTemp, CheckpointScope and CheckpointStore."""

from __future__ import annotations

import contextlib
import logging
from collections.abc import Callable
from datetime import date
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from loom.core.errors import InvalidType, InvalidUse, InvalidValue
from loom.etl import (
    CheckpointScope,
    ETLPipeline,
    ETLProcess,
    ETLRunner,
    ETLStep,
    FromTable,
    FromTemp,
    IntoTable,
    IntoTemp,
    RunAttempt,
    Sources,
)
from loom.etl.checkpoint import CheckpointStore
from loom.etl.compiler import ETLCompilationError, ETLCompiler
from loom.etl.declarative.source import SourceKind
from loom.etl.engines.polars._checkpoint import PolarsCheckpointIO
from loom.etl.event import EtlEvent
from loom.etl.testing import (
    InMemoryCatalog,
    InMemorySourceReader,
    InMemoryTargetWriter,
)
from loom.etl.testing._checkpoint import InMemoryCheckpointIO
from tests.unit.etl.checkpoint.conftest import StoreBackend
from tests.unit.etl.doubles import RunDateIgnoredParams


class NormalizedProduceStep(ETLStep[RunDateIgnoredParams]):
    sources = Sources(raw=FromTable("raw.orders"))
    target = IntoTemp("normalized")

    def execute(self, params: RunDateIgnoredParams, *, raw: Any) -> Any:  # type: ignore[override]
        return raw


class NormalizedConsumeStep(ETLStep[RunDateIgnoredParams]):
    normalized = FromTemp("normalized")
    target = IntoTable("mart.summary").replace()

    def execute(self, params: RunDateIgnoredParams, *, normalized: Any) -> Any:  # type: ignore[override]
        return normalized


class TempProcess(ETLProcess[RunDateIgnoredParams]):
    steps = [NormalizedProduceStep, NormalizedConsumeStep]


class TempPipeline(ETLPipeline[RunDateIgnoredParams]):
    processes = [TempProcess]


class RecordingCleaner:
    """Records the trees it is asked to delete."""

    def __init__(self) -> None:
        self.deleted: list[str] = []

    def delete_tree(self, path: str) -> None:
        self.deleted.append(path)


class FailingCleaner(RecordingCleaner):
    """Records the tree, then refuses to delete it."""

    def delete_tree(self, path: str) -> None:
        super().delete_tree(path)
        raise PermissionError("access denied")


class RunKeyProduceStep(NormalizedProduceStep):
    sources = Sources(raw=FromTable("raw.orders"))
    target = IntoTemp("normalized", scope=CheckpointScope.RUN_KEY)


class RunKeyProcess(ETLProcess[RunDateIgnoredParams]):
    steps = [RunKeyProduceStep, NormalizedConsumeStep]


class RunKeyPipeline(ETLPipeline[RunDateIgnoredParams]):
    processes = [RunKeyProcess]


@pytest.fixture
def catalog() -> InMemoryCatalog:
    return InMemoryCatalog(tables={"raw.orders": (), "mart.summary": ()})


class TestTempSpecConstruction:
    @pytest.mark.parametrize(
        "scope",
        [CheckpointScope.ATTEMPT, CheckpointScope.RUN_KEY],
    )
    def test_into_temp_scope_contract(self, scope: CheckpointScope) -> None:
        target = IntoTemp("orders", scope=scope)
        assert target.temp_name == "orders"
        assert target.scope is scope
        spec = target._to_spec()
        assert spec.temp_name == "orders"
        assert spec.temp_scope is scope

    def test_from_temp_to_spec_kind_is_temp(self) -> None:
        spec = FromTemp("orders")._to_spec("data")
        assert spec.kind is SourceKind.TEMP
        assert spec.temp_name == "orders"
        assert spec.alias == "data"


class TestCompilerTempValidation:
    @pytest.mark.parametrize(
        "step_type,check",
        [
            (
                NormalizedProduceStep,
                lambda plan: plan.target_binding.spec.temp_name == "normalized",
            ),
            (
                NormalizedConsumeStep,
                lambda plan: (
                    len(plan.source_bindings) == 1
                    and plan.source_bindings[0].alias == "normalized"
                    and plan.source_bindings[0].spec.kind is SourceKind.TEMP
                    and plan.source_bindings[0].spec.temp_name == "normalized"
                ),
            ),
        ],
    )
    def test_compile_step_temp_bindings(
        self,
        step_type: type[ETLStep[RunDateIgnoredParams]],
        check: Callable[[Any], bool],
    ) -> None:
        assert check(ETLCompiler().compile_step(step_type))

    def test_compile_pipeline_with_temp_passes(self, catalog: InMemoryCatalog) -> None:
        assert ETLCompiler(catalog).compile(TempPipeline) is not None

    @pytest.mark.parametrize(
        "pipeline_builder,error",
        [
            (
                lambda: _build_orphan_pipeline(),
                "normalized",
            ),
            (
                lambda: _build_parallel_same_group_pipeline(),
                "normalized",
            ),
        ],
    )
    def test_compile_pipeline_temp_errors(
        self,
        catalog: InMemoryCatalog,
        pipeline_builder: Callable[[], type[ETLPipeline[RunDateIgnoredParams]]],
        error: str,
    ) -> None:
        compiler = ETLCompiler(catalog)
        pipeline = pipeline_builder()
        with pytest.raises(ETLCompilationError, match=error):
            compiler.compile(pipeline)

    def test_compile_pipeline_sequential_step_sees_prior_parallel_temp(
        self,
        catalog: InMemoryCatalog,
    ) -> None:
        ETLCompiler(catalog).compile(_build_parallel_then_consume_pipeline())


class TestCheckpointStore:
    def test_a_store_needs_a_backend(self, tmp_path: Path) -> None:
        with pytest.raises(TypeError, match="backend"):
            CheckpointStore(str(tmp_path))  # type: ignore[call-arg]

    def test_a_run_key_temp_outlives_a_failed_attempt_and_ends_with_a_success(
        self, tmp_path: Path, backend: StoreBackend
    ) -> None:
        store = CheckpointStore(str(tmp_path), backend=backend.io)
        failed = RunAttempt.first(run_key="sales-2026")
        retry = failed.next_attempt()
        frame = backend.frame
        store.put("own", attempt=failed, scope=CheckpointScope.ATTEMPT, data=frame)
        store.put("shared", attempt=failed, scope=CheckpointScope.RUN_KEY, data=frame)

        store.close_attempt(failed, succeeded=False)

        with pytest.raises(FileNotFoundError):
            store.get("own", attempt=failed)
        assert backend.ids(store.get("shared", attempt=retry)) == [1]

        store.close_attempt(retry, succeeded=True)

        with pytest.raises(FileNotFoundError):
            store.get("shared", attempt=retry)

    def test_cleanup_run_key_deletes_an_abandoned_run(self, tmp_path: Path) -> None:
        store = CheckpointStore(str(tmp_path), backend=PolarsCheckpointIO({}))
        attempt = RunAttempt.first(run_key="sales-2026")
        data = pl.LazyFrame({"id": [1]})
        store.put("shared", attempt=attempt, scope=CheckpointScope.RUN_KEY, data=data)

        store.cleanup_run_key("sales-2026")

        with pytest.raises(FileNotFoundError):
            store.get("shared", attempt=attempt)

    @pytest.mark.parametrize(
        "scope,data,error,match",
        [
            (
                CheckpointScope.ATTEMPT,
                {"not": "a frame"},
                TypeError,
                "Polars backend expects polars.LazyFrame",
            ),
            (CheckpointScope.RUN_KEY, object(), ValueError, "run key"),
        ],
    )
    def test_store_put_validation(
        self,
        tmp_path: Path,
        scope: CheckpointScope,
        data: object,
        error: type[Exception],
        match: str,
    ) -> None:
        store = CheckpointStore(root=str(tmp_path), backend=PolarsCheckpointIO({}))
        with pytest.raises(error, match=match):
            store.put("x", attempt=RunAttempt.first(), scope=scope, data=data)

    def test_store_get_raises_when_missing(self, tmp_path: Path) -> None:
        store = CheckpointStore(root=str(tmp_path), backend=PolarsCheckpointIO({}))
        with pytest.raises(FileNotFoundError):
            store.get("missing", attempt=RunAttempt.first())


class TestRunnerTempCleanup:
    @pytest.mark.parametrize(
        ("frames", "run_key", "deleted"),
        [
            pytest.param(
                {"raw": pl.LazyFrame({"id": [1]})},
                "sales-2026",
                ["attempts/a-1", "run-keys/sales-2026"],
                id="success",
            ),
            pytest.param(
                {"raw": pl.LazyFrame({"id": [1]})}, None, ["attempts/a-1"], id="success-no-key"
            ),
            pytest.param({}, "sales-2026", ["attempts/a-1"], id="failure"),
        ],
    )
    def test_each_folder_is_deleted_once_when_the_attempt_ends(
        self, frames: dict[str, Any], run_key: str | None, deleted: list[str]
    ) -> None:
        cleaner = RecordingCleaner()
        runner = ETLRunner(
            InMemorySourceReader(frames),
            InMemoryTargetWriter(),
            checkpoint_store=CheckpointStore("mem://t", InMemoryCheckpointIO(), cleaner),
        )
        attempt = RunAttempt(run_id="r-1", attempt_id="a-1", run_key=run_key)

        with contextlib.suppress(InvalidType):
            runner.run(
                TempPipeline, RunDateIgnoredParams(run_date=date(2026, 1, 1)), attempt=attempt
            )

        assert cleaner.deleted == [f"mem://t/{folder}" for folder in deleted]

    def test_a_cleanup_that_fails_is_logged_and_does_not_stop_the_next(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        cleaner = FailingCleaner()
        runner = ETLRunner(
            InMemorySourceReader({"raw": pl.LazyFrame({"id": [1]})}),
            InMemoryTargetWriter(),
            checkpoint_store=CheckpointStore("mem://t", InMemoryCheckpointIO(), cleaner),
        )

        runner.run(
            TempPipeline,
            RunDateIgnoredParams(run_date=date(2026, 1, 1)),
            attempt=RunAttempt(run_id="r-1", attempt_id="a-1", run_key="sales-2026"),
        )

        assert cleaner.deleted == ["mem://t/attempts/a-1", "mem://t/run-keys/sales-2026"]
        assert caplog.messages.count(EtlEvent.CHECKPOINT_CLEANUP_FAILED) == 2

    @pytest.mark.parametrize("run_key", [None, "sales-2026"], ids=["no-run-key", "run-key"])
    def test_a_selection_that_keeps_no_step_leaves_the_run_key_temps(
        self, run_key: str | None
    ) -> None:
        cleaner = RecordingCleaner()
        runner = ETLRunner(
            InMemorySourceReader({}),
            InMemoryTargetWriter(),
            checkpoint_store=CheckpointStore("mem://t", InMemoryCheckpointIO(), cleaner),
        )

        runner.run(
            RunKeyPipeline,
            RunDateIgnoredParams(run_date=date(2026, 1, 1)),
            include=[],
            attempt=RunAttempt(run_id="r-1", attempt_id="a-1", run_key=run_key),
        )

        assert cleaner.deleted == ["mem://t/attempts/a-1"]

    @pytest.mark.parametrize(
        "include",
        [
            pytest.param(None, id="whole-pipeline"),
            pytest.param(["RunKeyProduceStep"], id="writer"),
            pytest.param(["NormalizedConsumeStep"], id="reader"),
        ],
    )
    def test_a_run_key_temp_without_a_run_key_is_refused_before_any_step(
        self, include: list[str] | None, caplog: pytest.LogCaptureFixture
    ) -> None:
        caplog.set_level(logging.INFO)
        runner = ETLRunner(
            InMemorySourceReader({}),
            InMemoryTargetWriter(),
        )

        with pytest.raises(InvalidUse, match="normalized.*run_key"):
            runner.run(
                RunKeyPipeline, RunDateIgnoredParams(run_date=date(2026, 1, 1)), include=include
            )

        assert EtlEvent.PIPELINE_STARTED not in caplog.messages

    def test_a_run_key_that_is_no_folder_name_is_refused_before_any_step(self) -> None:
        cleaner = RecordingCleaner()
        writer = InMemoryTargetWriter()
        runner = ETLRunner(
            InMemorySourceReader({"raw": pl.LazyFrame({"id": [1]})}),
            writer,
            checkpoint_store=CheckpointStore("mem://t", InMemoryCheckpointIO(), cleaner),
        )

        with pytest.raises(InvalidValue, match="checkpoint folder"):
            runner.run(
                TempPipeline,
                RunDateIgnoredParams(run_date=date(2026, 1, 1)),
                attempt=RunAttempt.first(run_key=".."),
            )

        assert (writer.written, cleaner.deleted) == ([], [])

    def test_cleanup_run_key_needs_a_temp_store(self) -> None:
        runner = ETLRunner(InMemorySourceReader({}), InMemoryTargetWriter())
        with pytest.raises(InvalidUse, match="storage.temp.root"):
            runner.cleanup_run_key("sales-2026")


def _build_orphan_pipeline() -> type[ETLPipeline[RunDateIgnoredParams]]:
    class OrphanProcess(ETLProcess[RunDateIgnoredParams]):
        steps = [NormalizedConsumeStep]

    class OrphanPipeline(ETLPipeline[RunDateIgnoredParams]):
        processes = [OrphanProcess]

    return OrphanPipeline


def _build_parallel_same_group_pipeline() -> type[ETLPipeline[RunDateIgnoredParams]]:
    class ParallelProcess(ETLProcess[RunDateIgnoredParams]):
        steps = [[NormalizedProduceStep, NormalizedConsumeStep]]

    class ParallelPipeline(ETLPipeline[RunDateIgnoredParams]):
        processes = [ParallelProcess]

    return ParallelPipeline


def _build_parallel_then_consume_pipeline() -> type[ETLPipeline[RunDateIgnoredParams]]:
    class ProduceA(ETLStep[RunDateIgnoredParams]):
        sources = Sources(raw=FromTable("raw.orders"))
        target = IntoTemp("norm_a")

        def execute(self, params: RunDateIgnoredParams, *, raw: Any) -> Any:  # type: ignore[override]
            return raw

    class ConsumeA(ETLStep[RunDateIgnoredParams]):
        norm_a = FromTemp("norm_a")
        target = IntoTable("mart.summary").replace()

        def execute(self, params: RunDateIgnoredParams, *, norm_a: Any) -> Any:  # type: ignore[override]
            return norm_a

    class Proc(ETLProcess[RunDateIgnoredParams]):
        steps = [[ProduceA], ConsumeA]

    class Pipeline(ETLPipeline[RunDateIgnoredParams]):
        processes = [Proc]

    return Pipeline
