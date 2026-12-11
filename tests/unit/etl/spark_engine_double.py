"""Spark engine counting double loaded only in Spark tests."""

from __future__ import annotations

from loom.etl.engines.spark.engine import SparkEtlEngine


class CountingSparkEtlEngine(SparkEtlEngine):
    """Record how often the Spark engine is constructed."""

    instances = 0

    def __init__(self) -> None:
        type(self).instances += 1
        super().__init__()
