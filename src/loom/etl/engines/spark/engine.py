"""Spark ETL engine for ETL runner wiring."""

from __future__ import annotations

from typing import Any, cast

from loom.core.errors import InvalidUse
from loom.etl.engines.spark._reader import SparkSourceReader
from loom.etl.engines.spark._writer import SparkTargetWriter
from loom.etl.lineage._config import LineageConfig
from loom.etl.lineage.sinks import RecordFrameTargetWriter, TargetLineageWriter
from loom.etl.ports.contracts import ClientCommandExecutor, SourceReader, TargetWriter
from loom.etl.runner._engines import EtlEngine
from loom.etl.storage._config import StorageConfig, StorageEngine
from loom.etl.storage._locator import StorageLocator


class SparkEtlEngine(EtlEngine):
    """Create Spark reader/writer pair from storage config."""

    def create_backends(
        self,
        config: StorageConfig,
        spark: Any = None,
    ) -> tuple[SourceReader, TargetWriter]:
        if spark is None:
            raise InvalidUse(
                "A SparkSession is required for the Spark ETL engine. "
                "Pass spark=<session> to ETLRunner.from_yaml() or ETLRunner.from_config()."
            )
        locator = StorageLocator.from_config(config, StorageEngine.SPARK)
        file_locator = config.to_file_locator()
        return (
            SparkSourceReader(spark, locator, file_locator=file_locator),
            SparkTargetWriter(
                spark,
                locator,
                missing_table_policy=config.missing_table_policy,
                file_locator=file_locator,
            ),
        )

    def create_lineage_writer(
        self,
        config: StorageConfig,
        lineage: LineageConfig,
        spark: Any = None,
    ) -> TargetLineageWriter:
        if spark is None:
            raise InvalidUse(
                "A SparkSession is required to configure observability.lineage "
                "with storage.engine='spark'."
            )
        locator = (
            StorageLocator.from_catalogs(config)
            if lineage.database
            else StorageLocator.under(lineage.to_table_path())
        )
        target_writer = SparkTargetWriter(
            spark,
            locator,
            missing_table_policy=config.missing_table_policy,
        )
        return TargetLineageWriter(cast(RecordFrameTargetWriter, target_writer))

    def create_client_executor(
        self,
        config: StorageConfig,
        spark: Any = None,
    ) -> ClientCommandExecutor | None:
        """Return ``None``: ClickHouse client steps do not apply to Spark yet."""
        _ = (config, spark)
        return None


__all__ = ["SparkEtlEngine"]
