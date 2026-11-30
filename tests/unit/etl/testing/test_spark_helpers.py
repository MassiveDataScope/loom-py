"""Tests for etl.testing.spark helper functions and runner internals."""

from __future__ import annotations

from importlib.metadata import PackageNotFoundError
from pathlib import Path
from typing import Any, cast

import pytest

from loom.core.errors.base import InternalError, InvalidUse
from loom.etl import ETLParams, ETLStep, FromConfig, FromTable, IntoTable
from loom.etl.declarative.expr._refs import TableRef
from loom.etl.declarative.target._table import ReplaceSpec
from loom.etl.schema._schema import LoomDtype
from loom.etl.testing import spark as spark_testing
from tests.unit.etl.testing.doubles import CollectedFrame, StubSparkSession, plain_schema


class TestSparkDeltaJarResolution:
    def test_delta_spark_version_returns_none_when_package_is_missing(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        def _raise(_: str) -> str:
            raise PackageNotFoundError

        monkeypatch.setattr(spark_testing, "version", _raise)
        assert spark_testing._delta_spark_version() is None

    def test_resolve_local_delta_jars_returns_none_when_home_has_no_ivy(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setattr(spark_testing.Path, "home", lambda: tmp_path)
        assert spark_testing._resolve_local_delta_jars() is None

    def test_resolve_local_delta_jars_uses_expected_version_and_antlr_fallback(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        jar_dir = tmp_path / ".ivy2" / "jars"
        jar_dir.mkdir(parents=True)
        (jar_dir / "io.delta_delta-spark_2.12-3.2.0.jar").touch()
        (jar_dir / "io.delta_delta-storage-3.2.0.jar").touch()
        (jar_dir / "org.antlr_antlr4-runtime-4.13.1.jar").touch()

        monkeypatch.setattr(spark_testing.Path, "home", lambda: tmp_path)
        monkeypatch.setattr(spark_testing, "_delta_spark_version", lambda: "3.2.0")

        jars = spark_testing._resolve_local_delta_jars()
        assert jars is not None
        assert len(jars) == 3
        assert all(path.exists() for path in jars)


class TestSparkFrameConversionsAndStubs:
    def test_an_empty_frame_converts_to_polars_keeping_its_columns(self) -> None:
        empty = spark_testing._spark_frame_to_polars(CollectedFrame(plain_schema(["id"]), []))

        assert (empty.columns, empty.height) == (["id"], 0)

    def test_spark_stub_reader_and_writer_store_and_return_values(self) -> None:
        frame = object()
        reader = spark_testing._SparkStubReader({"raw.orders": frame})
        writer = spark_testing._SparkCapturingWriter()

        spec = type("Spec", (), {"table_ref": TableRef("raw.orders"), "alias": "orders"})()
        assert reader.read(spec, None) is frame

        target = ReplaceSpec(table_ref=TableRef("staging.out"))
        writer.write(frame, target, None)
        assert writer.frame is frame
        assert writer.spec is target


class _Params(ETLParams):  # type: ignore[misc]
    pass


class _OrdersStep(ETLStep[_Params]):
    target = IntoTable("staging.out").replace()

    def execute(self, params: _Params) -> Any:  # type: ignore[override]
        return StubSparkSession().createDataFrame([(1, 20.0)], ["id", "amount"])


class _PassThroughStep(ETLStep[_Params]):
    orders = FromTable("raw.orders")
    target = IntoTable("staging.out").replace()

    def execute(self, params: _Params, *, orders: Any) -> Any:  # type: ignore[override]
        return orders


class _SilentStep(ETLStep[_Params]):
    target = IntoTable("staging.out").replace()

    def execute(self, params: _Params) -> Any:  # type: ignore[override]
        return None


class _TokenStep(ETLStep[_Params]):
    api_token = FromConfig("billing.api_token")
    target = IntoTable("staging.out").replace()

    def execute(self, params: _Params, *, api_token: str) -> Any:  # type: ignore[override]
        return StubSparkSession().createDataFrame([(api_token,)], ["token"])


@pytest.fixture
def runner() -> spark_testing.SparkStepRunner:
    return spark_testing.SparkStepRunner(cast(Any, StubSparkSession()))


class TestSparkStepRunner:
    def test_the_target_spec_needs_a_run_first(self, runner: spark_testing.SparkStepRunner) -> None:
        with pytest.raises(InvalidUse, match="No spec"):
            _ = runner.target_spec

    def test_a_run_returns_the_frame_the_step_wrote(
        self, runner: spark_testing.SparkStepRunner
    ) -> None:
        result = runner.run(_OrdersStep, _Params())

        assert result.to_polars().to_dicts() == [{"id": 1, "amount": 20.0}]

    def test_a_run_records_the_target_spec(self, runner: spark_testing.SparkStepRunner) -> None:
        runner.run(_OrdersStep, _Params())

        assert runner.target_spec == ReplaceSpec(table_ref=TableRef("staging.out"))

    def test_a_step_reads_what_was_seeded(self, runner: spark_testing.SparkStepRunner) -> None:
        runner.seed("raw.orders", [(1, 10.0)], ["id", "amount"])

        result = runner.run(_PassThroughStep, _Params())

        assert result.to_polars().to_dicts() == [{"id": 1, "amount": 10.0}]

    def test_a_step_that_writes_nothing_is_refused(
        self, runner: spark_testing.SparkStepRunner
    ) -> None:
        with pytest.raises(InternalError, match="Step produced no output"):
            runner.run(_SilentStep, _Params())

    def test_with_config_injects_fake_values(self, runner: spark_testing.SparkStepRunner) -> None:
        runner.with_config({"billing": {"api_token": "fake"}})

        result = runner.run(_TokenStep, _Params())

        assert result.to_polars()["token"].to_list() == ["fake"]

    def test_seed_temp_is_not_supported(self, runner: spark_testing.SparkStepRunner) -> None:
        with pytest.raises(NotImplementedError, match="seed_temp"):
            runner.seed_temp("normalized", [(1,)], ["id"])

    def test_typed_seeds_are_not_supported(self, runner: spark_testing.SparkStepRunner) -> None:
        with pytest.raises(NotImplementedError, match="schema="):
            runner.seed("raw.orders", [(1,)], ["id"], schema={"id": LoomDtype.INT64})
