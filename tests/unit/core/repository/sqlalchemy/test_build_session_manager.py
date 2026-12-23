"""``SessionManager.build``: the one constructor of a configured engine."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import text
from sqlalchemy.pool import NullPool

from loom.core.model.redaction import Dsn
from loom.core.stores.catalog import DEFAULT_STORE
from loom.core.stores.database import DatabaseConfig, PoolConfig, decode_database_config
from loom.core.stores.profile import (
    SERVER_PROFILE,
    WORKER_PROFILE,
    PoolDefaults,
    RuntimeProfile,
)
from loom.core.tracing.context import active_trace_id
from loom.stores.sqlalchemy.session_manager import SessionManager

_POSTGRES = "postgresql+asyncpg://app:secret@db.invalid/app"


def _pool_of(manager: SessionManager) -> Any:
    return manager.engine.sync_engine.pool


class TestBuildSessionManager:
    async def test_a_queue_pool_takes_the_resolved_values(self) -> None:
        config = DatabaseConfig(
            url=Dsn(_POSTGRES),
            pool=PoolConfig(size=3, max_overflow=1, timeout=4, recycle=60, pre_ping=False),
        )
        manager = SessionManager.build(config, SERVER_PROFILE, database=DEFAULT_STORE)
        try:
            pool = _pool_of(manager)
            assert pool.size() == 3
            assert pool._max_overflow == 1
            assert pool._timeout == 4
            assert pool._recycle == 60
            assert pool._pre_ping is False
        finally:
            await manager.close()

    async def test_undeclared_keys_come_from_the_profile(self) -> None:
        manager = SessionManager.build(
            DatabaseConfig(url=Dsn(_POSTGRES)), WORKER_PROFILE, database=DEFAULT_STORE
        )
        try:
            pool = _pool_of(manager)
            assert (pool.size(), pool._max_overflow, pool._timeout, pool._recycle) == (
                2,
                0,
                30,
                1800,
            )
            assert pool._pre_ping is True
        finally:
            await manager.close()

    async def test_an_in_memory_sqlite_omits_the_sizing_keys_and_starts(self) -> None:
        manager = SessionManager.build(
            DatabaseConfig(url=Dsn("sqlite+aiosqlite:///")), SERVER_PROFILE, database=DEFAULT_STORE
        )
        try:
            assert type(_pool_of(manager)).__name__ == "StaticPool"
        finally:
            await manager.close()

    async def test_a_sqlite_file_takes_every_key(self, tmp_path: Path) -> None:
        config = DatabaseConfig(url=Dsn(f"sqlite+aiosqlite:///{tmp_path / 'app.db'}"))
        manager = SessionManager.build(config, SERVER_PROFILE, database=DEFAULT_STORE)
        try:
            pool = _pool_of(manager)
            assert (pool.size(), pool._max_overflow, pool._timeout) == (5, 5, 10)
        finally:
            await manager.close()

    @pytest.mark.parametrize(
        ("section", "hidden"),
        [({}, True), ({"hide_parameters": False}, False)],
        ids=["default", "set"],
    )
    def test_hide_parameters_reaches_the_engine(
        self, section: dict[str, bool], hidden: bool
    ) -> None:
        config = decode_database_config(
            {"url": _POSTGRES, **section}, path="stores.db", environment=None
        )

        manager = SessionManager.build(config, SERVER_PROFILE, database=DEFAULT_STORE)

        assert manager.engine.sync_engine.hide_parameters is hidden

    async def test_manager_options_reach_the_manager(self) -> None:
        manager = SessionManager.build(
            DatabaseConfig(url=Dsn(_POSTGRES)),
            SERVER_PROFILE,
            session_settings=lambda: None,
            database=DEFAULT_STORE,
        )

        settled = manager.has_session_settings
        await manager.close()
        assert settled is True

    async def test_a_new_profile_applies_without_touching_the_contract(self) -> None:
        lambda_profile = RuntimeProfile(
            name="lambda",
            pool=PoolDefaults(size=1, max_overflow=0, timeout_s=5, recycle_s=300, pre_ping=True),
        )
        manager = SessionManager.build(
            DatabaseConfig(url=Dsn(_POSTGRES)), lambda_profile, database=DEFAULT_STORE
        )
        try:
            pool = _pool_of(manager)
            assert (pool.size(), pool._max_overflow, pool._timeout, pool._recycle) == (1, 0, 5, 300)
        finally:
            await manager.close()

    async def test_a_caller_pool_class_is_honoured(self) -> None:
        manager = SessionManager.build(
            DatabaseConfig(url=Dsn(_POSTGRES)),
            SERVER_PROFILE,
            poolclass=NullPool,
            database=DEFAULT_STORE,
        )
        try:
            assert type(_pool_of(manager)) is NullPool
        finally:
            await manager.close()


class TestTraceIdInjection:
    async def test_a_statement_inside_a_trace_carries_its_id(
        self, bulk_session_manager: SessionManager, statements: list[str]
    ) -> None:
        async with bulk_session_manager.engine.connect() as connection:
            with active_trace_id("review-42"):
                await connection.execute(text("SELECT 1"))
        assert statements == ["/* trace_id=review-42 */ SELECT 1"]

    @pytest.mark.parametrize(
        "trace_id",
        ["x */ SELECT 'injected' -- ", "review-42\n", "a" * 129],
        ids=["comment-end", "newline", "too-long"],
    )
    async def test_an_identifier_unsafe_in_a_comment_is_left_out(
        self, trace_id: str, bulk_session_manager: SessionManager, statements: list[str]
    ) -> None:
        async with bulk_session_manager.engine.connect() as connection:
            with active_trace_id(trace_id):
                await connection.execute(text("SELECT 1"))

        assert statements == ["SELECT 1"]
