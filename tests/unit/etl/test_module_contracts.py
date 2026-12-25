"""Normal runtime contract tests for ETL definition modules."""

from __future__ import annotations

import ast
import pkgutil
import tomllib
from collections.abc import Callable
from importlib.util import find_spec
from pathlib import Path
from types import ModuleType

import pytest

from loom.core.expr.nodes import EqExpr
from loom.etl.declarative.expr import col
from loom.etl.declarative.expr._predicate_dialect import ComparisonKind
from loom.testing import make


class TestModuleReloadContracts:
    @staticmethod
    def _reload_modules(
        reload_module: Callable[[str], ModuleType], *names: str
    ) -> dict[str, ModuleType]:
        return {name: reload_module(name) for name in names}

    def test_definition_modules_support_reload_contracts(
        self, reload_module: Callable[[str], ModuleType]
    ) -> None:
        modules = self._reload_modules(
            reload_module,
            "loom.etl.declarative._format",
            "loom.etl.declarative._read_options",
            "loom.etl.declarative._write_options",
            "loom.etl.declarative.target._file",
            "loom.etl.declarative.target._table",
            "loom.etl.declarative.target._temp",
            "loom.etl.schema._schema",
        )

        assert modules["loom.etl.declarative._format"].Format.CSV.value == "csv"
        assert modules["loom.etl.declarative._read_options"].CsvReadOptions().separator == ","
        assert (
            modules["loom.etl.declarative._write_options"].ParquetWriteOptions().compression
            == "zstd"
        )
        assert modules["loom.etl.declarative.target._file"].FileSpec is not None
        assert modules["loom.etl.declarative.target._table"].AppendSpec is not None
        assert modules["loom.etl.declarative.target._temp"].TempSpec is not None
        assert modules["loom.etl.schema._schema"].ColumnSchema is not None

    @pytest.mark.parametrize(
        "case",
        [
            "loom.etl.declarative.source-FromTable",
            "loom.etl.compiler-ETLCompiler",
            "loom.etl.executor-ETLExecutor",
            "loom.etl.declarative.target-IntoTable",
            "loom.etl.pipeline-ETLStep",
            "loom.etl.runner-ETLRunner",
            "loom.etl.schema-ColumnSchema",
            "loom.etl.storage-StorageConfig",
            "loom.etl.temp-TempStore",
            "loom.etl.testing-PolarsStepRunner",
            "loom.etl.compiler-InvalidStageError",
            "loom.etl.compiler-PipelinePlan",
            "loom.etl.lineage-LineageConfig",
            "loom.etl.lineage.sinks-TableLineageStore",
        ],
        ids=str,
    )
    def test_package_entrypoints_support_reload_contracts(
        self, case: str, reload_module: Callable[[str], ModuleType]
    ) -> None:
        module_name, exported_symbol = case.split("-", 1)
        module = reload_module(module_name)
        assert exported_symbol in module.__all__

    @pytest.mark.parametrize(
        "case",
        [
            "loom.etl.lineage._records-WriteContext",
            "loom.core.observability.protocol-LifecycleObserver",
            "loom.etl.lineage.sinks._protocol-LineageStore",
            "loom.etl.pipeline._params-ETLParams",
            "loom.etl.ports._contracts-TableDiscovery",
            "loom.etl.lineage._config-ETLObservabilityConfig",
        ],
        ids=str,
    )
    def test_internal_protocol_and_event_modules_support_reload_contracts(
        self, case: str, reload_module: Callable[[str], ModuleType]
    ) -> None:
        module_name, attribute_name = case.split("-", 1)
        module = reload_module(module_name)
        assert getattr(module, attribute_name) is not None

    def test_reload_sql_and_compiler_definition_modules_with_basic_usage(
        self, reload_module: Callable[[str], ModuleType]
    ) -> None:
        modules = self._reload_modules(
            reload_module,
            "loom.etl.compiler._errors",
            "loom.etl.declarative.target",
            "loom.etl.declarative.expr._predicate_dialect",
            "loom.etl.declarative.expr._sql_dialect",
        )

        compiler_errors = modules["loom.etl.compiler._errors"]
        target_variants = modules["loom.etl.declarative.target"]
        predicate_utils = modules["loom.etl.declarative.expr._sql_dialect"]

        class _Step:
            __qualname__ = "ReloadStep"

        issue = compiler_errors.ETLErrorCode.MISSING_TARGET.issue(component=_Step)
        err = compiler_errors.ETLCompilationError.from_issue(issue)
        assert err.code is compiler_errors.ETLErrorCode.MISSING_TARGET
        assert "ReloadStep" in str(err)
        assert "TargetSpec" in target_variants.__all__

        class _Dialect(predicate_utils.SqlPredicateDialect):
            def comparison(self, kind: ComparisonKind, column: str, value: object) -> str:
                return f"col:{column}=lit:{value!r}"

        node = make(EqExpr, left=col("a"), right=1)
        rendered = _Dialect(object()).render(node)
        assert rendered == 'col:"a"=lit:1'
        assert callable(predicate_utils.SqlPredicateDialect.render)

    def test_invalid_stage_error_is_exported_only_by_the_compiler(self) -> None:
        import loom.etl.compiler
        import loom.etl.runner

        assert loom.etl.runner.__all__ == ["ETLRunner", "RunAttempt"]
        assert find_spec("loom.etl.runner.errors") is None
        assert not hasattr(loom.etl.compiler, "filter_plan")

    def test_reload_source_and_target_modules_with_real_builder_calls(
        self, reload_module: Callable[[str], ModuleType]
    ) -> None:
        modules = self._reload_modules(
            reload_module, "loom.etl.declarative.source._from", "loom.etl.declarative.target._into"
        )
        source_mod = modules["loom.etl.declarative.source._from"]
        target_mod = modules["loom.etl.declarative.target._into"]

        from loom.etl.declarative.expr._params import params
        from loom.etl.declarative.expr._refs import col

        source_spec = (
            source_mod.FromTable("raw.orders")
            .where(col("year") == params.run_date.year)
            .columns("id", "amount")
            .parse_json("payload", list[str])
            ._to_spec("orders")
        )
        assert source_spec.alias == "orders"
        assert source_spec.columns == ("id", "amount")
        assert source_spec.json_columns[0].column == "payload"

        file_spec = (
            source_mod.FromFile("s3://bucket/events.json", format=source_mod.Format.JSON)
            .columns("id")
            .parse_json("body", list[str])
            ._to_spec("events")
        )
        assert file_spec.path == "s3://bucket/events.json"
        assert file_spec.columns == ("id",)
        assert file_spec.json_columns[0].column == "body"

        target = target_mod.IntoTable("staging.orders").replace_partitions(
            values={"year": params.run_date.year}
        )
        compiled_target = target._to_spec()
        assert compiled_target.table_ref.ref == "staging.orders"
        assert compiled_target.physical_partitions == ("year",)

        file_target = target_mod.IntoFile(
            "/var/lib/loom/out.csv", format=target_mod.Format.CSV
        )._to_spec()
        assert file_target.path == "/var/lib/loom/out.csv"

        temp_target = target_mod.IntoTemp("parts", is_fan_in=True)._to_spec()
        assert temp_target.temp_name == "parts"

    @pytest.mark.parametrize(
        "case",
        [
            "loom.etl.declarative.target._history-IntoHistory",
            "loom.etl.runner._core-ETLRunner",
            "loom.etl.runner._engines-ETLEngines",
            "loom.etl.runner.config_loader-_load_yaml",
            "loom.etl.storage._locator-StorageLocator",
            "loom.etl.storage._file_locator-MappingFileLocator",
        ],
        ids=str,
    )
    def test_runtime_modules_support_reload_contracts(
        self, case: str, reload_module: Callable[[str], ModuleType]
    ) -> None:
        module_name, attribute_name = case.split("-", 1)
        if attribute_name == "_load_yaml":
            attribute_name = "ETLConfig"
        module = reload_module(module_name)
        assert getattr(module, attribute_name) is not None


class TestStableRuntimeContracts:
    def test_lazy_pipeline_exports_resolve(self) -> None:
        from loom.etl.pipeline import ETLParams, ETLProcess, ETLStep

        assert ETLParams is not None
        assert ETLStep is not None
        assert ETLProcess is not None

    def test_lazy_sql_exports_resolve(self) -> None:
        from loom.etl.declarative.expr._sql_dialect import SqlPredicateDialect
        from loom.etl.pipeline import StepSQL
        from loom.etl.pipeline._sql import resolve_sql

        assert StepSQL is not None
        assert callable(resolve_sql)
        assert callable(SqlPredicateDialect.literal)

    def test_schema_structural_types_compose_normally(self) -> None:
        from loom.etl.schema._schema import (
            ColumnSchema,
            DatetimeType,
            ListType,
            LoomDtype,
            StructField,
            StructType,
        )

        payload = StructType(
            fields=(
                StructField("ts", DatetimeType("us", "UTC")),
                StructField("tags", ListType(inner=LoomDtype.UTF8)),
            )
        )
        schema = (
            ColumnSchema("id", LoomDtype.INT64, nullable=False),
            ColumnSchema("payload", payload),
        )
        assert schema[0].nullable is False
        assert isinstance(schema[1].dtype, StructType)

    def test_storage_protocols_runtime_checkable_contracts(self) -> None:
        from loom.etl.declarative.expr._refs import TableRef
        from loom.etl.ports import (
            SourceReader,
            SQLExecutor,
            TableDiscovery,
            TargetWriter,
        )
        from loom.etl.schema._schema import ColumnSchema, LoomDtype

        class _Catalog:
            def exists(self, ref: TableRef) -> bool:
                return ref.ref == "raw.orders"

            def columns(self, ref: TableRef) -> tuple[str, ...]:
                return ("id",)

            def schema(self, ref: TableRef) -> tuple[ColumnSchema, ...] | None:
                return (ColumnSchema("id", LoomDtype.INT64),)

            def update_schema(self, ref: TableRef, schema: tuple[ColumnSchema, ...]) -> None:
                return None

        class _Reader:
            def read(self, spec: object, params_instance: object) -> object:
                return object()

            def execute_sql(self, frames: dict[str, object], query: str) -> object:
                return object()

        class _Writer:
            def write(self, frame: object, spec: object, params_instance: object) -> None:
                return None

        assert isinstance(_Catalog(), TableDiscovery)
        assert isinstance(_Reader(), SourceReader)
        assert isinstance(_Reader(), SQLExecutor)
        assert isinstance(_Writer(), TargetWriter)

    def test_temp_scope_enum_values_are_stable(
        self, reload_module: Callable[[str], ModuleType]
    ) -> None:
        scope = reload_module("loom.etl.declarative._temp_scope").TempScope

        assert scope.ATTEMPT.value == "attempt"
        assert scope.RUN_KEY.value == "run_key"

    @pytest.mark.parametrize(
        "builder,name",
        [
            ("FromTable", "table_ref"),
            ("FromTable", "predicates"),
            ("FromTable", "json_columns"),
            ("FromFile", "path"),
            ("FromFile", "format"),
            ("FromFile", "json_columns"),
            ("FromTemp", "temp_name"),
            ("FromClickHouse", "table_ref"),
            ("FromClickHouse", "predicates"),
            ("IntoTemp", "temp_name"),
            ("IntoTemp", "scope"),
            ("IntoTemp", "is_fan_in"),
        ],
    )
    def test_builders_do_not_expose_what_they_declare(self, builder: str, name: str) -> None:
        import loom.etl.declarative.source as source
        import loom.etl.declarative.target as target

        owner = getattr(source, builder, None) or getattr(target, builder)

        assert not hasattr(owner, name)

    def test_the_root_is_only_a_docstring(self) -> None:
        tree = ast.parse(Path("src/loom/etl/__init__.py").read_text(encoding="utf-8"))

        assert len(tree.body) == 1
        assert ast.get_docstring(tree)


class TestTestingHelpersDeclareTheirPytestDependency:
    """The public testing helpers define pytest fixtures, so pytest is declared."""

    def test_the_testing_extra_declares_pytest(self) -> None:
        pyproject = tomllib.loads(Path("pyproject.toml").read_text(encoding="utf-8"))
        extra = pyproject["project"]["optional-dependencies"]["testing"]
        assert any(item.startswith("pytest") for item in extra)

    def test_a_missing_pytest_names_the_extra_to_install(self) -> None:
        for module in ("src/loom/etl/testing/spark.py", "src/loom/etl/testing/__init__.py"):
            source = Path(module).read_text(encoding="utf-8")
            assert "loom-kernel[testing]" in source


class TestEngineContractsCoverEveryEtlModule:
    """The engine contracts name their sources, so each new module must join one list."""

    @pytest.mark.parametrize(
        ("contract", "left_out"),
        [
            pytest.param(
                "Outside the engines, the runner and testing, "
                "no ETL module imports Polars or Spark directly",
                {"engines", "runner", "testing"},
                id="polars-and-spark",
            ),
            pytest.param(
                "Only testing imports the engines; the runner finds them by entry point",
                {"engines", "testing"},
                id="engines",
            ),
        ],
    )
    def test_the_sources_and_the_left_out_modules_are_every_etl_module(
        self, contract: str, left_out: set[str]
    ) -> None:
        import loom.etl

        pyproject = tomllib.loads(Path("pyproject.toml").read_text(encoding="utf-8"))
        contracts = pyproject["tool"]["importlinter"]["contracts"]
        sources = next(item for item in contracts if item["name"] == contract)["source_modules"]
        every_module = {module.name for module in pkgutil.iter_modules(loom.etl.__path__)}

        assert {name.removeprefix("loom.etl.") for name in sources} | left_out == every_module
