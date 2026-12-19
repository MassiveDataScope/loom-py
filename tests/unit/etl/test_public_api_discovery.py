"""Public API discoverability tests for ETL package modules."""

from __future__ import annotations

import importlib
import subprocess
import sys

import pytest

_WITHOUT_ENGINES = """
import sys

for name in ("polars", "pyspark", "deltalake", "pyarrow"):
    sys.modules[name] = None

import loom.etl
import loom.etl.runner

print([name for name in sys.modules if name.startswith("loom.etl.engines")])
"""


class TestPublicApiDiscovery:
    @pytest.mark.parametrize(
        "module_name",
        [
            "loom.etl",
            "loom.etl.compiler",
            "loom.etl.executor",
            "loom.etl.lineage",
            "loom.etl.lineage.sinks",
            "loom.etl.maintenance",
            "loom.etl.declarative",
            "loom.etl.declarative.target",
            "loom.etl.pipeline",
            "loom.etl.runner",
            "loom.etl.schema",
            "loom.etl.storage",
            "loom.etl.checkpoint",
            "loom.etl.testing",
        ],
    )
    def test_all_exports_are_resolvable(self, module_name: str) -> None:
        module = importlib.import_module(module_name)
        exported = getattr(module, "__all__", ())
        for name in exported:
            assert getattr(module, name) is not None

    def test_lazy_modules_raise_attribute_error_for_unknown_symbol(self) -> None:
        pipeline_module = importlib.import_module("loom.etl.pipeline")

        with pytest.raises(AttributeError, match="has no attribute"):
            _ = pipeline_module.DOES_NOT_EXIST

    def test_top_level_aliases_are_discoverable(self) -> None:
        etl = importlib.import_module("loom.etl")

        for symbol in (
            "ETLParams",
            "ETLStep",
            "ETLProcess",
            "ETLPipeline",
            "ETLRunner",
            "FromTable",
            "IntoTable",
            "TableRef",
            "StepSQL",
        ):
            assert hasattr(etl, symbol)

    def test_the_facade_and_the_runner_import_without_any_engine(self) -> None:
        done = subprocess.run(
            [sys.executable, "-c", _WITHOUT_ENGINES], capture_output=True, text=True, check=False
        )

        assert (done.returncode, done.stdout.strip()) == (0, "[]"), done.stderr
