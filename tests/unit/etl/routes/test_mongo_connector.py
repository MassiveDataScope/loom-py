"""The connector of a ``backend: mongo`` store: built from its section, opening nothing."""

from __future__ import annotations

from collections.abc import Callable

import pytest

from loom.core.plugins.optional import MissingExtraError
from loom.core.stores.catalog import MONGO_BACKEND, StoreSpec
from loom.etl.engines.polars._connectors import MongoConnector
from loom.etl.engines.polars.engine import PolarsETLEngine
from loom.etl.engines.polars.sources._mongo_table import MongoTableReader
from tests.helpers.extras import MONGO_ISLAND, without_extra


class TestMongoStoreConnector:
    def test_the_polars_engine_registers_it_read_only(self) -> None:
        connector = PolarsETLEngine.store_connectors[MONGO_BACKEND]

        assert (connector, connector.write_modes) == (MongoConnector, frozenset())

    def test_a_section_is_read_with_the_table_reader(
        self, mongo_store: Callable[..., StoreSpec]
    ) -> None:
        connector = MongoConnector.from_store(mongo_store())

        assert isinstance(connector.reader, MongoTableReader)

    def test_a_missing_extra_fails_when_it_is_built(
        self, monkeypatch: pytest.MonkeyPatch, mongo_store: Callable[..., StoreSpec]
    ) -> None:
        spec = mongo_store()
        without_extra(monkeypatch, ["pymongo"], [MONGO_ISLAND])

        with pytest.raises(MissingExtraError, match="needs the 'mongo' extra"):
            MongoConnector.from_store(spec)
