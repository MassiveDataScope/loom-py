"""Tests for etl.testing.spark jar resolution and runner internals."""

from __future__ import annotations

import os
from importlib import metadata
from pathlib import Path
from typing import Any, cast

import pytest

from loom.core.errors.base import InternalError, InvalidUse
from loom.etl.declarative.expr._refs import TableRef
from loom.etl.declarative.source import FromConfig
from loom.etl.declarative.target import IntoTable
from loom.etl.declarative.target._table import ReplaceSpec
from loom.etl.pipeline import ETLParams, ETLStep
from loom.etl.schema._schema import LoomDtype
from loom.etl.testing import spark as spark_testing
from loom.testing import make
from tests.unit.etl.testing.doubles import CollectedFrame, StubSparkSession, plain_schema


class TestDeltaJars:
    @pytest.mark.parametrize(
        ("ivy_dir", "environment", "expected"),
        [
            ("/explicit/ivy", {"LOOM_SPARK_IVY_DIR": "/env/ivy"}, Path("/explicit/ivy")),
            (None, {"LOOM_SPARK_IVY_DIR": "/env/ivy"}, Path("/env/ivy")),
            (None, {}, None),
        ],
        ids=["explicit-override", "environment", "no-override"],
    )
    def test_selects_the_ivy_directory(
        self,
        monkeypatch: pytest.MonkeyPatch,
        ivy_dir: str | None,
        environment: dict[str, str],
        expected: Path | None,
    ) -> None:
        monkeypatch.delenv("LOOM_SPARK_IVY_DIR", raising=False)
        monkeypatch.setattr(os, "environ", os.environ.copy() | environment)

        jars = spark_testing._DeltaJars.from_environment(ivy_dir)

        assert jars.ivy_dir == expected

    @pytest.mark.parametrize(
        ("environment", "expected"),
        [({"LOOM_SPARK_OFFLINE": "1"}, True), ({}, False)],
        ids=["requested", "unset"],
    )
    def test_reads_the_offline_flag(
        self, monkeypatch: pytest.MonkeyPatch, environment: dict[str, str], expected: bool
    ) -> None:
        monkeypatch.delenv("LOOM_SPARK_OFFLINE", raising=False)
        monkeypatch.setattr(os, "environ", os.environ.copy() | environment)

        jars = spark_testing._DeltaJars.from_environment()

        assert jars.is_offline is expected

    def test_delta_version_is_none_when_the_package_is_missing(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def missing_version(_: str) -> str:
            raise metadata.PackageNotFoundError

        monkeypatch.setattr(metadata, "version", missing_version)

        jars = spark_testing._DeltaJars.from_environment()

        assert jars.delta_version is None

    def test_looks_for_downloaded_jars_in_the_home_ivy_directory(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("HOME", str(tmp_path))

        jars = spark_testing._DeltaJars.from_environment()

        assert jars.downloaded_dir == tmp_path / ".ivy2" / "jars"

    def test_returns_none_when_the_jar_directory_is_missing(self, tmp_path: Path) -> None:
        jars = make(spark_testing._DeltaJars, downloaded_dir=tmp_path / "jars")

        downloaded = jars.find_downloaded()

        assert downloaded is None

    @pytest.mark.parametrize(
        ("delta_version", "spark_jar", "storage_jar"),
        [
            ("3.2.0", "io.delta_delta-spark_2.12-3.2.0.jar", "io.delta_delta-storage-3.2.0.jar"),
            (None, "io.delta_delta-spark_2.12-3.3.2.jar", "io.delta_delta-storage-3.3.2.jar"),
        ],
        ids=["installed-version", "latest-candidates"],
    )
    def test_finds_the_delta_and_antlr_jars(
        self, tmp_path: Path, delta_version: str | None, spark_jar: str, storage_jar: str
    ) -> None:
        (tmp_path / "io.delta_delta-spark_2.12-3.2.0.jar").touch()
        (tmp_path / "io.delta_delta-spark_2.12-3.3.2.jar").touch()
        (tmp_path / "io.delta_delta-storage-3.2.0.jar").touch()
        (tmp_path / "io.delta_delta-storage-3.3.2.jar").touch()
        (tmp_path / "org.antlr_antlr4-runtime-4.13.1.jar").touch()
        jars = make(spark_testing._DeltaJars, downloaded_dir=tmp_path, delta_version=delta_version)

        downloaded = jars.find_downloaded()

        assert downloaded == (
            tmp_path / spark_jar,
            tmp_path / storage_jar,
            tmp_path / "org.antlr_antlr4-runtime-4.13.1.jar",
        )


class TestSparkCapturingWriter:
    def test_empty_output_keeps_its_columns(self) -> None:
        frame = make(CollectedFrame, schema=plain_schema(["id"]), rows=[])
        writer = spark_testing._SparkCapturingWriter()
        writer.write(frame, make(ReplaceSpec, table_ref=TableRef("staging.out")), None)

        assert writer.result is not None
        assert writer.result.to_polars().to_dict(as_series=False) == {"id": []}


class _Params(ETLParams):  # type: ignore[misc]
    pass


class _OrdersStep(ETLStep[_Params]):
    target = IntoTable("staging.out").replace()

    def execute(self, params: _Params) -> Any:  # type: ignore[override]
        return StubSparkSession().createDataFrame([(1, 20.0)], ["id", "amount"])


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
