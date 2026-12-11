"""Fixtures for the ETL lineage tests."""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path

import pytest

from loom.core.model.redaction import Dsn
from loom.etl.lineage._config import LineageConfig
from loom.etl.lineage.sinks import LineageStore, TableLineageStore
from loom.etl.runner._engines import EtlEngines
from loom.etl.storage import MissingTablePolicy, StorageConfig, StorageDefaults, TablePathConfig
from loom.testing import make


@pytest.fixture
def polars_lineage_store(
    tmp_path: Path, etl_engines: EtlEngines
) -> Callable[[MissingTablePolicy], LineageStore]:
    """Build a store over the Polars lineage writer, with lineage under ``runs``."""

    def build(policy: MissingTablePolicy) -> LineageStore:
        storage = make(
            StorageConfig,
            missing_table_policy=policy,
            defaults=make(
                StorageDefaults,
                table_path=make(TablePathConfig, uri=Dsn(str(tmp_path / "lake"))),
            ),
        )
        lineage = make(LineageConfig, enabled=True, root=Dsn(str(tmp_path / "runs")))
        return TableLineageStore(
            etl_engines.load("polars").for_run(storage).lineage_writer(lineage)
        )

    return build
