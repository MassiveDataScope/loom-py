"""Fixtures for ETL Spark integration tests.

Requires ``pyspark>=3.5`` and ``delta-spark>=3.2`` to be installed.
The entire package is skipped automatically when either is absent.

The ``spark`` session fixture lives in ``tests/unit/etl/engines/conftest.py``.
"""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path

import pytest

from tests.unit.etl.doubles import lake

pytest.importorskip("pyspark")
pytest.importorskip("delta")

from pyspark.sql import DataFrame, SparkSession  # noqa: E402

from loom.core.plugins.entrypoints import InstalledEntryPoints  # noqa: E402
from loom.etl.declarative.expr._refs import TableRef  # noqa: E402
from loom.etl.engines.spark._reader import SparkSourceReader  # noqa: E402
from loom.etl.engines.spark._writer import SparkTargetWriter  # noqa: E402
from loom.etl.lineage._records import RunStatus, StepRunRecord  # noqa: E402
from loom.etl.testing.spark import SparkStepRunner  # noqa: E402
from loom.testing import make  # noqa: E402
from tests.unit.etl.engine_doubles import COUNTING_REAL_SPARK_ENGINE  # noqa: E402
from tests.unit.etl.engines.doubles import LakeFolder
from tests.unit.etl.spark_engine_double import CountingSparkETLEngine  # noqa: E402


@pytest.fixture
def counting_spark_installed(installed: InstalledEntryPoints) -> InstalledEntryPoints:
    """An installed set whose Spark engine records construction."""
    CountingSparkETLEngine.instances = 0
    return installed.with_entries(COUNTING_REAL_SPARK_ENGINE)


@pytest.fixture
def record() -> StepRunRecord:
    """Lineage record of one successful step, run without a key."""
    return make(StepRunRecord, attempt_id="attempt-1", run_key=None, status=RunStatus.SUCCESS)


@pytest.fixture
def step_runner(spark: SparkSession) -> SparkStepRunner:
    """Fresh SparkStepRunner per test — no Delta I/O, in-memory only."""
    return SparkStepRunner(spark)


@pytest.fixture
def spark_root(tmp_path: Path) -> Path:
    """Temporary Delta catalog root, cleaned up after each test by pytest's ``tmp_path``."""
    return tmp_path


@pytest.fixture
def spark_reader(spark: SparkSession, spark_root: Path) -> SparkSourceReader:
    """SparkSourceReader pointing at spark_root."""
    return SparkSourceReader(spark, lake(spark_root))


@pytest.fixture
def spark_writer(
    spark: SparkSession,
    spark_root: Path,
) -> SparkTargetWriter:
    """SparkTargetWriter pointing at spark_root."""
    return SparkTargetWriter(spark, lake(spark_root))


@pytest.fixture
def read_spark_table(spark: SparkSession, lake_folder: LakeFolder) -> Callable[[str], DataFrame]:
    """Factory fixture that reads Delta table ``ref`` of the lake of the test."""

    def _read(ref: str) -> DataFrame:
        path = lake_folder.table_path(TableRef(ref))
        return spark.read.format("delta").load(str(path))

    return _read


@pytest.fixture
def seed_spark_table(
    spark: SparkSession,
    lake_folder: LakeFolder,
) -> Callable[[str | TableRef, DataFrame], Path]:
    """Factory fixture that writes a Spark DataFrame as a real Delta table
    and registers its schema in the catalog.

    Returns:
        ``seed(ref, data) -> Path``
    """

    def _seed(ref: str | TableRef, data: DataFrame) -> Path:
        table_ref = TableRef(ref) if isinstance(ref, str) else ref
        path = lake_folder.table_path(table_ref)
        path.mkdir(parents=True, exist_ok=True)
        data.write.format("delta").mode("overwrite").save(str(path))
        return path

    return _seed
