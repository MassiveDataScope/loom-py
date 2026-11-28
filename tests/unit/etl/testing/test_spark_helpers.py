"""Tests for etl.testing.spark helper functions and runner internals."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta, timezone
from importlib.metadata import PackageNotFoundError
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest

from loom.etl import ETLParams, ETLStep, FromConfig, IntoTable
from loom.etl.declarative.expr._refs import TableRef
from loom.etl.declarative.target._table import ReplaceSpec
from loom.etl.schema._schema import LoomDtype
from loom.etl.testing import spark as spark_testing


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


def _field(name: str, type_name: str = "long", *fields: SimpleNamespace) -> SimpleNamespace:
    return SimpleNamespace(
        name=name, dataType=SimpleNamespace(typeName=lambda: type_name, fields=list(fields))
    )


def _plain_schema(columns: list[str]) -> SimpleNamespace:
    return SimpleNamespace(fields=[_field(name) for name in columns])


class _Row:
    """A collected Spark row; ``asDict(recursive=True)`` turns nested rows into dicts."""

    def __init__(self, values: dict[str, Any]) -> None:
        self._values = values

    def asDict(self, recursive: bool = False) -> dict[str, Any]:
        return {
            name: value.asDict(recursive=True) if recursive and isinstance(value, _Row) else value
            for name, value in self._values.items()
        }


@dataclass(frozen=True)
class _Frame:
    schema: SimpleNamespace
    rows: list[_Row]

    @property
    def columns(self) -> list[str]:
        return [field.name for field in self.schema.fields]

    def collect(self) -> list[_Row]:
        return self.rows


_CUSTOMER = _field("customer", "struct", _field("name", "string"))


class TestRowsInUtc:
    @pytest.mark.parametrize(
        ("frame", "expected"),
        [
            pytest.param(
                _Frame(_plain_schema(["id", "amount"]), [_Row({"id": 1, "amount": 10.0})]),
                [{"id": 1, "amount": 10.0}],
                id="flat",
            ),
            pytest.param(
                _Frame(
                    SimpleNamespace(fields=[_field("id"), _CUSTOMER]),
                    [_Row({"id": 1, "customer": _Row({"name": "Ada"})})],
                ),
                [{"id": 1, "customer": {"name": "Ada"}}],
                id="struct-without-timestamp-as-dict",
            ),
        ],
    )
    def test_rows_come_out_as_dicts(self, frame: _Frame, expected: list[dict[str, Any]]) -> None:
        assert spark_testing.rows_in_utc(frame) == expected

    def test_a_timestamp_comes_out_as_the_same_instant_in_utc(self) -> None:
        placed = datetime(2026, 11, 28, 12, tzinfo=timezone(timedelta(hours=2)))
        frame = _Frame(
            SimpleNamespace(fields=[_field("placed", "timestamp")]), [_Row({"placed": placed})]
        )

        rows = spark_testing.rows_in_utc(frame)

        assert repr(rows) == repr([{"placed": datetime(2026, 11, 28, 10, tzinfo=UTC)}])


class TestSparkFrameConversionsAndStubs:
    def test_an_empty_frame_converts_to_polars_keeping_its_columns(self) -> None:
        empty = spark_testing._spark_frame_to_polars(_Frame(_plain_schema(["id"]), []))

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


class TestSparkStepRunner:
    def test_target_spec_guard_and_run_path(self, monkeypatch: pytest.MonkeyPatch) -> None:
        class _Spark:
            def _create_dataframe(self, data: list[tuple[Any, ...]], columns: list[str]) -> Any:
                return _Frame(
                    _plain_schema(columns),
                    [_Row(dict(zip(columns, row, strict=True))) for row in data],
                )

            def __getattr__(self, name: str) -> Any:
                if name == "createDataFrame":
                    return self._create_dataframe
                raise AttributeError(name)

        runner = spark_testing.SparkStepRunner(_Spark())
        with pytest.raises(RuntimeError, match="No spec"):
            _ = runner.target_spec

        runner.seed("raw.orders", [(1, 10.0)], ["id", "amount"])

        monkeypatch.setattr(spark_testing.ETLCompiler, "compile_step", lambda _self, _cls: object())

        def _fake_run_step(self: Any, _plan: Any, _params: Any) -> None:
            frame = _Spark()._create_dataframe([(1, 20.0)], ["id", "amount"])
            writer = self._writer
            writer.write(frame, ReplaceSpec(table_ref=TableRef("staging.out")), None)

        monkeypatch.setattr(spark_testing.ETLExecutor, "run_step", _fake_run_step)

        result = runner.run(type("DummyStep", (), {}), object())
        assert result.to_polars().shape == (1, 2)
        assert isinstance(runner.target_spec, ReplaceSpec)

    def test_raises_when_step_produces_no_output(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        class _Spark:
            def _create_dataframe(
                self,
                data: list[tuple[Any, ...]],
                columns: list[str],  # noqa: ARG002
            ) -> Any:
                return object()

            def __getattr__(self, name: str) -> Any:
                if name == "createDataFrame":
                    return self._create_dataframe
                raise AttributeError(name)

        runner = spark_testing.SparkStepRunner(_Spark()).seed("raw.orders", [(1,)], ["id"])
        monkeypatch.setattr(spark_testing.ETLCompiler, "compile_step", lambda _self, _cls: object())
        monkeypatch.setattr(
            spark_testing.ETLExecutor, "run_step", lambda _self, _plan, _params: None
        )

        step_type = type("DummyStep", (), {})
        params = object()
        with pytest.raises(RuntimeError, match="Step produced no output"):
            runner.run(step_type, params)

    def test_with_config_injects_fake_values(self) -> None:
        class _Params(ETLParams):  # type: ignore[misc]
            pass

        class _Step(ETLStep[_Params]):
            api_token = FromConfig("respondio.api_token")
            target = IntoTable("staging.out").replace()

            def execute(self, params: _Params, *, api_token: str) -> Any:  # type: ignore[override]
                return _Frame(_plain_schema(["token"]), [_Row({"token": api_token})])

        runner = spark_testing.SparkStepRunner(cast(Any, object()))
        runner.with_config({"respondio": {"api_token": "fake"}})

        result = runner.run(_Step, _Params())

        assert result.to_polars()["token"].to_list() == ["fake"]

    def test_seed_temp_is_not_supported(self) -> None:
        runner = spark_testing.SparkStepRunner(cast(Any, object()))

        with pytest.raises(NotImplementedError, match="seed_temp"):
            runner.seed_temp("normalized", [(1,)], ["id"])

    def test_typed_seeds_are_not_supported(self) -> None:
        runner = spark_testing.SparkStepRunner(cast(Any, object()))

        with pytest.raises(NotImplementedError, match="schema="):
            runner.seed("raw.orders", [(1,)], ["id"], schema={"id": LoomDtype.INT64})
