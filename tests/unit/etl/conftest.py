"""Shared fixtures for ETL unit tests."""

from __future__ import annotations

import importlib
import shutil
from collections.abc import Callable, Generator
from datetime import date
from pathlib import Path
from types import ModuleType
from typing import TYPE_CHECKING

import pytest
import yaml

from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.etl.pipeline import ETLParams
from loom.etl.ports._engines import ETLEngines
from loom.testing import make
from tests.helpers.deploy_checks import FailingCheckModule, write_failing_check_module
from tests.unit.etl.engine_doubles import (
    COUNTING_DOUBLE_AS_SPARK,
    COUNTING_POLARS_ENGINE,
    CountingETLEngine,
)

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

    from tests.unit.etl.engines.doubles import LakeFolder
    from tests.unit.etl.test_config_loader import ConfigFiles


@pytest.fixture
def counting_installed(installed: InstalledEntryPoints) -> InstalledEntryPoints:
    """An installed set whose ETL engines record construction."""
    CountingETLEngine.instances = 0
    CountingETLEngine.run_calls = 0
    CountingETLEngine.backend_calls = 0
    CountingETLEngine.lineage_calls = 0
    CountingETLEngine.client_calls = 0
    CountingETLEngine.temp_calls = 0
    CountingETLEngine.lineage_refs = []
    CountingETLEngine.table_path_uris = []
    return installed.with_entries(COUNTING_POLARS_ENGINE, COUNTING_DOUBLE_AS_SPARK)


@pytest.fixture
def etl_engines(installed: InstalledEntryPoints) -> ETLEngines:
    """ETL engines selected from the session's installed entry points."""
    return make(ETLEngines, installed=installed)


@pytest.fixture(scope="session")
def spark() -> Generator[SparkSession, None, None]:
    """Local SparkSession with Delta Lake extensions, skipped when pyspark or delta is absent.

    Scoped to the test session to avoid the ~5s JVM startup cost per test.
    """
    pytest.importorskip("pyspark")
    pytest.importorskip("delta")
    from loom.etl.testing.spark import SparkTestSession

    with SparkTestSession.start(app="loom-etl-spark-tests", parallelism=1) as session:
        yield session


class OrdersParams(ETLParams):
    run_date: date
    countries: tuple[str, ...]


class CustomersParams(ETLParams):
    run_date: date


@pytest.fixture
def orders_params() -> OrdersParams:
    return OrdersParams(run_date=date(2024, 1, 5), countries=("ES", "FR"))


SPARK_ENGINE_TESTS = Path(__file__).parent / "engines" / "test_spark"


def _needs_spark(item: pytest.Item) -> bool:
    """Whether the test requests the Spark session or lives with the Spark engine tests."""
    return "spark" in getattr(item, "fixturenames", ()) or item.path.is_relative_to(
        SPARK_ENGINE_TESTS
    )


@pytest.hookimpl(tryfirst=True)
def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    """Mark every test that needs the Spark session and run reload-contract tests last.

    A test that needs Spark gets the ``spark`` marker, so the lanes select Spark by
    ``-m spark`` wherever the test lives. The hook runs before ``-m`` deselects. A
    fixture that reaches ``spark`` through ``request.getfixturevalue`` hides it from
    the closure and marks its Spark parameter with
    ``pytest.param(..., marks=pytest.mark.spark)`` instead.

    ``tests/unit/etl/test_module_contracts.py`` intentionally uses
    ``importlib.reload`` on ETL modules. Running those tests before other ETL
    unit tests can invalidate class/enum identity assumptions in already-loaded
    test modules, so that file moves to the end of collection.
    """
    for item in items:
        if _needs_spark(item):
            item.add_marker(pytest.mark.spark)

    target = Path("tests/unit/etl/test_module_contracts.py").as_posix()
    items.sort(key=lambda item: target in item.nodeid)


@pytest.fixture
def reload_module() -> Generator[Callable[[str], ModuleType], None, None]:
    """Reload modules for one test and restore the objects already imported by the suite."""
    namespaces: dict[ModuleType, dict[str, object]] = {}

    def reload(name: str) -> ModuleType:
        module = importlib.import_module(name)
        if module not in namespaces:
            namespaces[module] = vars(module).copy()
        return importlib.reload(module)

    yield reload

    for module, namespace in reversed(namespaces.items()):
        vars(module).clear()
        vars(module).update(namespace)


@pytest.fixture
def lake_folder(tmp_path: Path) -> LakeFolder:
    """The lake of a test, under its temporary folder."""
    from tests.unit.etl.engines.doubles import LakeFolder

    return make(LakeFolder, root=tmp_path)


@pytest.fixture
def lake_storage(tmp_path: Path) -> dict[str, object]:
    """Storage config shared by runner YAML and direct runner tests."""
    return {"defaults": {"table_path": {"uri": str(tmp_path / "lake")}}}


@pytest.fixture
def check(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> FailingCheckModule:
    module = write_failing_check_module(tmp_path)
    monkeypatch.syspath_prepend(str(module.directory))
    return module


@pytest.fixture
def runner_yaml(tmp_path: Path, lake_storage: dict[str, object], check: FailingCheckModule) -> str:
    """A deployed runner YAML that triggers the failing *check*."""
    area, key = check.trigger.split(".")
    document = {"storage": lake_storage, "checks": check.checks_section(), area: {key: True}}
    path = tmp_path / "etl.yaml"
    path.write_text(yaml.safe_dump(document), encoding="utf-8")
    return str(path)


@pytest.fixture
def split_tree(tmp_path: Path) -> Path:
    root = tmp_path / "split"
    shutil.copytree(Path(__file__).resolve().parents[2] / "fixtures/config/split_storage", root)
    return root


@pytest.fixture
def files(tmp_path: Path) -> ConfigFiles:
    from tests.unit.etl.test_config_loader import ConfigFiles

    return ConfigFiles(tmp_path)
