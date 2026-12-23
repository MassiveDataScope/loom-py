"""The API, the worker and a streaming sink build the same pool from the same section."""

from __future__ import annotations

from typing import Any

import pytest

from loom.core.config import ConfigContext
from loom.core.stores.database import DatabaseConfig

from .conftest import PoolManagerAt, PoolSettings

_POSTGRES = "postgresql+asyncpg://app:secret@db.invalid/app"
_FULL_POOL = {"size": 3, "max_overflow": 1, "timeout": 4, "recycle": 60, "pre_ping": False}


class TestEntrypointsSamePool:
    def test_a_fully_declared_pool_is_identical_in_every_entry_point(
        self,
        pool_settings: PoolSettings,
        api_manager: PoolManagerAt,
        worker_manager: PoolManagerAt,
        streaming_manager: PoolManagerAt,
    ) -> None:
        database = {"url": _POSTGRES, "pool": _FULL_POOL}

        settings = {
            pool_settings(api_manager(database)),
            pool_settings(worker_manager(database)),
            pool_settings(streaming_manager(database)),
        }

        assert settings == {(3, 1, 4, 60, False)}

    def test_the_same_section_reads_identically_wherever_it_lives(self) -> None:
        database = {"url": _POSTGRES, "pool": _FULL_POOL, "connect_args": {"command_timeout": 5}}
        store = {"backend": "sqlalchemy", **database}
        ctx = ConfigContext.from_dict({"stores": {"default": store, "warehouse": store}})

        assert DatabaseConfig.load(ctx, "default") == DatabaseConfig.load(ctx, "warehouse")

    def test_without_a_pool_the_api_takes_the_server_profile(
        self, pool_settings: PoolSettings, api_manager: PoolManagerAt
    ) -> None:
        assert pool_settings(api_manager({"url": _POSTGRES})) == (5, 5, 10, 1800, True)

    def test_without_a_pool_the_worker_takes_the_worker_profile(
        self, pool_settings: PoolSettings, worker_manager: PoolManagerAt
    ) -> None:
        # SC-003: a prefork worker of 8 processes opens at most 8 x (2 + 0) = 16 connections.
        assert pool_settings(worker_manager({"url": _POSTGRES})) == (2, 0, 30, 1800, True)

    @pytest.mark.parametrize(
        ("manager_fixture", "expected"),
        [("api_manager", (1, 5, 10, 1800, True)), ("worker_manager", (1, 0, 30, 1800, True))],
        ids=["api", "worker"],
    )
    def test_one_declared_key_changes_only_that_key(
        self,
        request: pytest.FixtureRequest,
        pool_settings: PoolSettings,
        manager_fixture: str,
        expected: tuple[Any, ...],
    ) -> None:
        build: PoolManagerAt = request.getfixturevalue(manager_fixture)
        assert pool_settings(build({"url": _POSTGRES, "pool": {"size": 1}})) == expected
