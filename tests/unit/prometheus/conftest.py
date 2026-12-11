"""Fixtures shared by the Prometheus adapter unit tests."""

from __future__ import annotations

from collections.abc import AsyncIterator
from pathlib import Path

import pytest
from prometheus_client import CollectorRegistry

from loom.core.model.redaction import Dsn
from loom.core.stores.catalog import DEFAULT_STORE
from loom.core.stores.database import DatabaseConfig, PoolConfig
from loom.core.stores.profile import SERVER_PROFILE
from loom.prometheus.db_pool import PrometheusPoolMetrics
from loom.stores.sqlalchemy.session_manager import SessionManager
from loom.testing import make
from tests.unit.prometheus.doubles import InstrumentContract, PoolManagerFactory, PoolSample


@pytest.fixture
def instrument_contract() -> InstrumentContract:
    def contract(registry: CollectorRegistry) -> set[tuple[str, str, str, tuple[str, ...]]]:
        labelnames: dict[str, tuple[str, ...]] = {
            str(getattr(collector, "_name", "")): tuple(getattr(collector, "_labelnames", ()))
            for collector in registry._collector_to_names
        }
        return {
            (metric.name, metric.documentation, metric.type, labelnames.get(metric.name, ()))
            for metric in registry.collect()
        }

    return contract


@pytest.fixture
def registry() -> CollectorRegistry:
    """A registry of the test's own."""
    return CollectorRegistry()


@pytest.fixture
def unclosed_pool_manager(tmp_path: Path, registry: CollectorRegistry) -> PoolManagerFactory:
    """Build session managers that the test must close itself."""

    def build(*, size: int = 1, instrumented: bool = True) -> SessionManager:
        config = make(
            DatabaseConfig,
            url=Dsn(f"sqlite+aiosqlite:///{tmp_path / 'app.db'}"),
            pool=make(PoolConfig, size=size, max_overflow=0, timeout=1),
        )
        sink = (
            PrometheusPoolMetrics(registry, application="shop", entrypoint="server")
            if instrumented
            else None
        )
        return SessionManager.build(
            config, SERVER_PROFILE, pool_metrics=sink, database=DEFAULT_STORE
        )

    return build


@pytest.fixture
async def pool_manager(
    unclosed_pool_manager: PoolManagerFactory,
) -> AsyncIterator[PoolManagerFactory]:
    """Keep every built session manager alive and close it at teardown."""
    built: list[SessionManager] = []

    def build(*, size: int = 1, instrumented: bool = True) -> SessionManager:
        manager = unclosed_pool_manager(size=size, instrumented=instrumented)
        built.append(manager)
        return manager

    yield build
    for manager in built:
        await manager.close()


@pytest.fixture
def pool_sample(registry: CollectorRegistry) -> PoolSample:
    """Reader of the pool series the shop server reports for its default database."""
    labels = {"application": "shop", "entrypoint": "server", "database": "default"}

    def sample(name: str) -> float | None:
        return registry.get_sample_value(name, labels)

    return sample
