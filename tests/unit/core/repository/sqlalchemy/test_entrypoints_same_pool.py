"""The API, the worker and a streaming sink build the same pool from the same section."""

from __future__ import annotations

from typing import Any

import pytest

from loom.composition import AppConfig
from loom.core.config import ConfigContext
from loom.core.model import LoomStruct
from loom.core.stores.catalog import DEFAULT_STORE
from loom.core.stores.database import load_database_config
from loom.core.stores.profile import SERVER_PROFILE, STREAMING_PROFILE
from loom.stores.sqlalchemy.plugin import SQLAlchemyStorePlugin
from loom.stores.sqlalchemy.session_manager import SessionManager
from loom.streaming.nodes._table import IntoTable
from loom.streaming.nodes._table.config import resolve_sqlalchemy_table_config
from loom.testing import make
from tests.helpers.composition import ExecutorCommits, composition_project
from tests.helpers.persistence import build_backend, catalog_of

_POSTGRES = "postgresql+asyncpg://app:secret@db.invalid/app"
_FULL_POOL = {"size": 3, "max_overflow": 1, "timeout": 4, "recycle": 60, "pre_ping": False}


class _Row(LoomStruct):
    id: int


def _pool_settings(manager: SessionManager) -> tuple[Any, ...]:
    pool: Any = manager.engine.sync_engine.pool
    return (pool.size(), pool._max_overflow, pool.timeout(), pool._recycle, pool._pre_ping)  # noqa: SLF001


def _api_manager(database: dict[str, Any]) -> SessionManager:
    ctx = ConfigContext.from_dict(
        {
            "stores": {
                "default": {"backend": "sqlalchemy", **database},
                "settings": {"cursors": {"signing": "ephemeral"}},
            },
        }
    )
    wiring = build_backend(SQLAlchemyStorePlugin(), ctx, (), SERVER_PROFILE)
    factory: Any = wiring.uow_factory
    return factory._session_manager


def _worker_manager(database: dict[str, Any]) -> SessionManager:
    pytest.importorskip("celery")
    runtime = pytest.importorskip("loom.celery.runtime").CeleryRuntime()
    celery = {"broker_url": "memory://", "result_backend": "cache+memory://"}
    project = composition_project(
        ConfigContext.from_dict(
            {"stores": {"default": {"backend": "sqlalchemy", **database}}, "celery": celery}
        ),
        app=make(AppConfig, name="worker"),
    )
    factory: Any = ExecutorCommits.of(project.compose(runtime)).uow_factory()
    return factory._session_manager


def _streaming_manager(database: dict[str, Any]) -> SessionManager:
    ctx = ConfigContext.from_dict(
        {
            "stores": {"warehouse": {"backend": "sqlalchemy", **database}},
            "streaming": {"sinks": {"orders_sink": {"store": "warehouse"}}},
        }
    )
    node = IntoTable(payload=_Row, table="orders", name="orders_sink")
    resolved = resolve_sqlalchemy_table_config(node, ctx, catalog_of(ctx))
    return SessionManager.build(resolved.database, STREAMING_PROFILE, database=DEFAULT_STORE)


class TestEntrypointsSamePool:
    def test_a_fully_declared_pool_is_identical_in_every_entry_point(self) -> None:
        database = {"url": _POSTGRES, "pool": _FULL_POOL}

        settings = {
            _pool_settings(_api_manager(database)),
            _pool_settings(_worker_manager(database)),
            _pool_settings(_streaming_manager(database)),
        }

        assert settings == {(3, 1, 4, 60, False)}

    def test_the_same_section_reads_identically_wherever_it_lives(self) -> None:
        database = {"url": _POSTGRES, "pool": _FULL_POOL, "connect_args": {"command_timeout": 5}}
        store = {"backend": "sqlalchemy", **database}
        ctx = ConfigContext.from_dict({"stores": {"default": store, "warehouse": store}})

        assert load_database_config(ctx, "default") == load_database_config(ctx, "warehouse")

    def test_without_a_pool_the_api_takes_the_server_profile(self) -> None:
        assert _pool_settings(_api_manager({"url": _POSTGRES})) == (5, 5, 10, 1800, True)

    def test_without_a_pool_the_worker_takes_the_worker_profile(self) -> None:
        # SC-003: a prefork worker of 8 processes opens at most 8 x (2 + 0) = 16 connections.
        assert _pool_settings(_worker_manager({"url": _POSTGRES})) == (2, 0, 30, 1800, True)

    @pytest.mark.parametrize(
        ("build", "expected"),
        [(_api_manager, (1, 5, 10, 1800, True)), (_worker_manager, (1, 0, 30, 1800, True))],
        ids=["api", "worker"],
    )
    def test_one_declared_key_changes_only_that_key(
        self, build: Any, expected: tuple[Any, ...]
    ) -> None:
        assert _pool_settings(build({"url": _POSTGRES, "pool": {"size": 1}})) == expected
