"""Spark runner construction from the installed engine entry points."""

from __future__ import annotations

from pyspark.sql import SparkSession

from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.etl.runner import ETLRunner
from tests.unit.etl.spark_engine_double import CountingSparkEtlEngine


class TestETLRunnerEngine:
    def test_from_spark_forwards_installed(
        self, spark: SparkSession, counting_spark_installed: InstalledEntryPoints
    ) -> None:
        ETLRunner.from_spark(spark, installed=counting_spark_installed)

        assert CountingSparkEtlEngine.instances == 1
