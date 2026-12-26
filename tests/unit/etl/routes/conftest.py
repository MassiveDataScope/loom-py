"""Fixtures of the store-route tests."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from contextlib import nullcontext
from typing import Any, Protocol, Self

import pytest
from adbc_driver_manager.dbapi import DataError, IntegrityError, ProgrammingError
from sqlalchemy.engine import URL, make_url

from loom.core.config import ConfigContext
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.core.stores.catalog import DEFAULT_STORE, StoreCatalog, StoreSpec
from loom.etl.storage._routing import TableRouting

POSTGRES_URL = "postgresql+asyncpg://reader@db.example:6543/shop"
UNRESOLVABLE_STORE = {"backend": "sqlalchemy", "url": "${oc.env:NOT_SET}"}


class StoreConfigs(Protocol):
    def __call__(
        self, *, routes: Mapping[str, str] | None = None, **stores: Mapping[str, Any]
    ) -> ConfigContext: ...


@pytest.fixture
def store_config() -> StoreConfigs:
    """A local configuration of *stores*, ``default`` being Postgres, and table *routes*."""

    def build(
        *, routes: Mapping[str, str] | None = None, **stores: Mapping[str, Any]
    ) -> ConfigContext:
        declared = {"default": {"backend": "sqlalchemy", "url": POSTGRES_URL}, **stores}
        tables = [{"name": name, "store": store} for name, store in (routes or {}).items()]
        return ConfigContext.from_dict(
            {"stores": declared, "storage": {"tables": tables}}, environment="local"
        )

    return build


@pytest.fixture
def default_store(
    store_config: StoreConfigs, installed: InstalledEntryPoints
) -> Callable[..., StoreSpec]:
    """The ``default`` store with *section* written over its Postgres defaults."""

    def build(**section: Any) -> StoreSpec:
        written = {"backend": "sqlalchemy", "url": POSTGRES_URL, **section}
        config = store_config(default=written)
        return StoreCatalog.from_config(config, installed=installed).specs[DEFAULT_STORE]

    return build


@pytest.fixture
def routed(store_config: StoreConfigs, installed: InstalledEntryPoints) -> TableRouting:
    """``shop.order`` routed to the ``default`` store."""
    return TableRouting.from_routes({"shop.order": "default"}, store_config(), installed)


@pytest.fixture
def mongo_routed(store_config: StoreConfigs, installed: InstalledEntryPoints) -> TableRouting:
    """``shop.order`` routed to a ``default`` store on MongoDB."""
    config = store_config(default={"backend": "mongo"})
    return TableRouting.from_routes({"shop.order": "default"}, config, installed)


@pytest.fixture
def mongo_store(
    store_config: StoreConfigs, installed: InstalledEntryPoints
) -> Callable[[], StoreSpec]:
    """A ``default`` store on MongoDB."""

    def build() -> StoreSpec:
        section = {"backend": "mongo", "url": "mongodb://db.example:27017", "database": "shop"}
        config = store_config(default=section)
        return StoreCatalog.from_config(config, installed=installed).specs[DEFAULT_STORE]

    return build


class RecordingIsland:
    """The ADBC island double, its own connection and cursor: records what it is asked."""

    DataError = DataError
    IntegrityError = IntegrityError
    ProgrammingError = ProgrammingError

    def __init__(self) -> None:
        self.conninfo = ""
        self.statements: list[str] = []
        self.closed = False
        self.committed = False

    def parse_url(self, url: str) -> URL:
        return make_url(url)

    def connect(self, conninfo: str) -> Any:
        self.conninfo = conninfo
        return self

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *error: object) -> None:
        self.closed = True

    def cursor(self) -> nullcontext[Self]:
        return nullcontext(self)

    def execute(self, statement: str) -> None:
        self.statements.append(statement)

    def commit(self) -> None:
        self.committed = True


@pytest.fixture
def island() -> RecordingIsland:
    return RecordingIsland()
