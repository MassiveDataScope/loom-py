"""Connection-pool metrics: gauges at scrape time, checkout timing and timeouts."""

from __future__ import annotations

import gc
from pathlib import Path

import pytest
from prometheus_client import CollectorRegistry
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from sqlalchemy.pool import AsyncAdaptedQueuePool

from loom.core.environment import Environment
from loom.http.fastapi.app import create_app
from loom.prometheus.db_pool import PrometheusPoolMetrics
from tests.helpers.composition import write_project
from tests.unit.prometheus.doubles import PoolManagerFactory, PoolSample


class TestDbPoolMetrics:
    async def test_gauges_reflect_the_pool_when_scraped(
        self, pool_manager: PoolManagerFactory, pool_sample: PoolSample
    ) -> None:
        manager = pool_manager(size=2)

        assert pool_sample("loom_db_pool_checked_out") == 0
        async with manager.engine.connect():
            assert pool_sample("loom_db_pool_checked_out") == 1
            assert pool_sample("loom_db_pool_size") == 2
            assert pool_sample("loom_db_pool_overflow") == 0

    async def test_the_instrumented_pool_logs_under_sqlalchemys_namespace(
        self, pool_manager: PoolManagerFactory
    ) -> None:
        manager = pool_manager()

        assert not manager.engine.sync_engine.pool.logger.name.startswith("loom.")

    async def test_each_checkout_is_timed(
        self, pool_manager: PoolManagerFactory, pool_sample: PoolSample
    ) -> None:
        manager = pool_manager()

        async with manager.engine.connect():
            pass
        async with manager.engine.connect():
            pass
        async with manager.engine.connect():
            pass
        await manager.close()

        assert pool_sample("loom_db_pool_checkout_seconds_count") == 3

    async def test_a_checkout_that_runs_out_of_time_is_counted(
        self, pool_manager: PoolManagerFactory, pool_sample: PoolSample
    ) -> None:
        manager = pool_manager()

        async with manager.engine.connect():
            with pytest.raises(PoolTimeoutError):
                async with manager.engine.connect():
                    pass
        await manager.close()

        assert pool_sample("loom_db_pool_checkout_timeouts_total") == 1

    async def test_without_a_sink_the_pool_is_the_dialect_default(
        self, pool_manager: PoolManagerFactory, registry: CollectorRegistry
    ) -> None:
        manager = pool_manager(instrumented=False)

        assert type(manager.engine.sync_engine.pool) is AsyncAdaptedQueuePool
        assert not [m for m in registry.collect() if m.name.startswith("loom_db_pool")]

    def test_several_sinks_can_share_one_registry(self, registry: CollectorRegistry) -> None:
        PrometheusPoolMetrics(registry, application="shop", entrypoint="server")
        PrometheusPoolMetrics(registry, application="shop", entrypoint="worker")

    async def test_a_collected_engine_stops_being_reported(
        self, pool_manager: PoolManagerFactory, pool_sample: PoolSample
    ) -> None:
        manager = pool_manager()
        await manager.close()
        del manager
        gc.collect()

        assert pool_sample("loom_db_pool_size") is None

    def test_create_app_with_prometheus_enabled_reports_its_pool(
        self, tmp_path: Path, registry: CollectorRegistry
    ) -> None:
        config_path = write_project(
            tmp_path,
            observability={"prometheus": {"enabled": True}},
            store={"backend": "sqlalchemy", "url": f"sqlite+aiosqlite:///{tmp_path / 'app.db'}"},
        )

        create_app(config_path, metrics_registry=registry, environment=Environment.TEST)

        labels = {"application": "config-demo", "entrypoint": "server", "database": "default"}
        assert registry.get_sample_value("loom_db_pool_size", labels) == 5

    def test_create_app_without_prometheus_reports_no_pool(
        self, tmp_path: Path, registry: CollectorRegistry
    ) -> None:
        config_path = write_project(
            tmp_path,
            store={"backend": "sqlalchemy", "url": f"sqlite+aiosqlite:///{tmp_path / 'app.db'}"},
        )

        create_app(config_path, metrics_registry=registry, environment=Environment.TEST)

        assert not [m for m in registry.collect() if m.name.startswith("loom_db_pool")]

    async def test_a_rebuilt_engine_replaces_the_series_of_the_previous_one(
        self, pool_manager: PoolManagerFactory, registry: CollectorRegistry
    ) -> None:
        _previous = pool_manager(size=1)
        _rebuilt = pool_manager(size=3)

        sizes = [
            sample.value
            for metric in registry.collect()
            if metric.name == "loom_db_pool_size"
            for sample in metric.samples
        ]
        assert sizes == [3]
