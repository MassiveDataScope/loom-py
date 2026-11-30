"""``build_session_manager``: the one constructor of a configured engine."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import event
from sqlalchemy.pool import NullPool

from loom.core.model.redaction import Dsn, RedactedMap, Secret
from loom.core.stores.catalog import DEFAULT_STORE
from loom.core.stores.database import DatabaseConfig, PoolConfig, decode_database_config
from loom.core.stores.profile import (
    SERVER_PROFILE,
    WORKER_PROFILE,
    PoolDefaults,
    RuntimeProfile,
)
from loom.stores.sqlalchemy import session_manager as session_manager_module
from loom.stores.sqlalchemy.session_manager import (
    SessionManager,
    async_engine_from_config,
    build_session_manager,
)

_POSTGRES = "postgresql+asyncpg://app:secret@db.invalid/app"
_SQLITE = "sqlite+aiosqlite:///:memory:"


def _pool_of(manager: SessionManager) -> Any:
    return manager.engine.sync_engine.pool


class TestBuildSessionManager:
    async def test_a_queue_pool_takes_the_resolved_values(self) -> None:
        config = DatabaseConfig(
            url=Dsn(_POSTGRES),
            pool=PoolConfig(size=3, max_overflow=1, timeout=4, recycle=60, pre_ping=False),
        )
        manager = build_session_manager(config, SERVER_PROFILE, database=DEFAULT_STORE)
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
        manager = build_session_manager(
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
        manager = build_session_manager(
            DatabaseConfig(url=Dsn("sqlite+aiosqlite:///")), SERVER_PROFILE, database=DEFAULT_STORE
        )
        try:
            assert type(_pool_of(manager)).__name__ == "StaticPool"
        finally:
            await manager.close()

    async def test_a_sqlite_file_takes_every_key(self, tmp_path: Path) -> None:
        config = DatabaseConfig(url=Dsn(f"sqlite+aiosqlite:///{tmp_path / 'app.db'}"))
        manager = build_session_manager(config, SERVER_PROFILE, database=DEFAULT_STORE)
        try:
            pool = _pool_of(manager)
            assert (pool.size(), pool._max_overflow, pool._timeout) == (5, 5, 10)
        finally:
            await manager.close()

    @pytest.mark.parametrize(
        ("section", "hidden"),
        [({}, False), ({"hide_parameters": True}, True)],
        ids=["default", "set"],
    )
    def test_hide_parameters_reaches_the_engine(
        self, section: dict[str, bool], hidden: bool
    ) -> None:
        config = decode_database_config({"url": _POSTGRES, **section}, path="stores.db")

        manager = build_session_manager(config, SERVER_PROFILE, database=DEFAULT_STORE)

        assert manager.engine.sync_engine.hide_parameters is hidden

    def test_manager_options_pass_through(self, monkeypatch: pytest.MonkeyPatch) -> None:
        seen: dict[str, Any] = {}

        class _Recording(SessionManager):
            def __init__(self, url: str, **kwargs: Any) -> None:
                seen.update(kwargs)
                super().__init__(url, **kwargs)

        monkeypatch.setattr(session_manager_module, "SessionManager", _Recording)

        build_session_manager(
            DatabaseConfig(url=Dsn(_POSTGRES)),
            SERVER_PROFILE,
            inject_trace_id=False,
            database=DEFAULT_STORE,
        )

        assert seen["inject_trace_id"] is False

    async def test_a_new_profile_applies_without_touching_the_contract(self) -> None:
        lambda_profile = RuntimeProfile(
            name="lambda",
            pool=PoolDefaults(size=1, max_overflow=0, timeout_s=5, recycle_s=300, pre_ping=True),
        )
        manager = build_session_manager(
            DatabaseConfig(url=Dsn(_POSTGRES)), lambda_profile, database=DEFAULT_STORE
        )
        try:
            pool = _pool_of(manager)
            assert (pool.size(), pool._max_overflow, pool._timeout, pool._recycle) == (1, 0, 5, 300)
        finally:
            await manager.close()

    async def test_a_caller_pool_class_is_honoured(self) -> None:
        manager = build_session_manager(
            DatabaseConfig(url=Dsn(_POSTGRES)),
            SERVER_PROFILE,
            poolclass=NullPool,
            database=DEFAULT_STORE,
        )
        try:
            assert type(_pool_of(manager)) is NullPool
        finally:
            await manager.close()


class TestAsyncEngineFromConfig:
    @pytest.mark.parametrize(
        ("credentials", "expected"),
        [
            ({}, _POSTGRES),
            ({"username": "ops"}, "postgresql+asyncpg://ops:secret@db.invalid/app"),
            ({"password": Secret("own")}, "postgresql+asyncpg://app:own@db.invalid/app"),
        ],
        ids=["url-credentials", "username-wins", "password-wins"],
    )
    async def test_explicit_credentials_win_over_the_url(
        self, credentials: dict[str, Any], expected: str
    ) -> None:
        engine = async_engine_from_config(DatabaseConfig(url=Dsn(_POSTGRES), **credentials))

        url = engine.url.render_as_string(hide_password=False)
        await engine.dispose()
        assert url == expected

    async def test_the_client_options_reach_the_driver(self) -> None:
        config = DatabaseConfig(url=Dsn(_SQLITE), connect_args=RedactedMap({"timeout": 3}))
        engine = async_engine_from_config(config, poolclass=NullPool)
        received: dict[str, Any] = {}
        event.listen(engine.sync_engine, "do_connect", lambda *args: received.update(args[3]))

        async with engine.connect():
            pass
        await engine.dispose()

        assert received["timeout"] == 3

    def test_the_caller_cannot_pass_connect_args_again(self) -> None:
        with pytest.raises(TypeError, match="connect_args"):
            async_engine_from_config(DatabaseConfig(url=Dsn(_POSTGRES)), connect_args={})
