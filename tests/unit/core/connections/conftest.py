from collections.abc import Callable
from typing import Any

import pytest

from loom.core.config import ConfigContext
from loom.core.connections import ClickHouseConnection
from loom.core.stores.catalog import StoreKey
from loom.etl.storage._config import (
    StorageConfig,
    convert_storage_config,
    normalise_storage_section,
)
from tests.helpers.persistence import catalog_of

SinkConnectionAt = Callable[[dict[str, Any]], ClickHouseConnection]
StorageAt = Callable[[dict[str, Any]], StorageConfig]


@pytest.fixture
def storage() -> StorageAt:
    return lambda sections: convert_storage_config(normalise_storage_section(sections))


@pytest.fixture
def sink_connection() -> SinkConnectionAt:
    def resolve(store: dict[str, Any]) -> ClickHouseConnection:
        from loom.streaming.nodes._table.config import _clickhouse_connection

        ctx = ConfigContext.from_dict({"stores": {"warehouse": {"backend": "clickhouse", **store}}})
        return _clickhouse_connection(catalog_of(ctx).specs[StoreKey("warehouse")])

    return resolve
