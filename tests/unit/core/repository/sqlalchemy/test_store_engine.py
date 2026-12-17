"""Async engine creation and connections for a relational store."""

from __future__ import annotations

from typing import Any

import pytest
from sqlalchemy import event
from sqlalchemy.ext.asyncio import AsyncEngine
from sqlalchemy.pool import NullPool

from loom.core.model.redaction import Dsn, RedactedMap, Secret
from loom.core.stores.database import DatabaseConfig, IsolationLevel
from loom.stores.sqlalchemy import StoreEngine
from loom.testing import make

_POSTGRES = "postgresql+asyncpg://app:secret@db.invalid/app"


class _Connected(Exception):
    """Stops a connection attempt once the driver arguments are recorded."""


async def _driver_arguments(engine: AsyncEngine) -> dict[str, Any]:
    received: dict[str, Any] = {}

    def record(dialect: Any, record: Any, cargs: Any, cparams: dict[str, Any]) -> None:
        received.update(cparams)
        raise _Connected

    event.listen(engine.sync_engine, "do_connect", record)
    with pytest.raises(_Connected):
        await engine.connect()
    await engine.dispose()
    return received


class TestStoreEngineCreate:
    @pytest.mark.parametrize(
        ("credentials", "expected"),
        [
            ({}, _POSTGRES),
            ({"username": "ops"}, "postgresql+asyncpg://ops:secret@db.invalid/app"),
            ({"password": Secret("own")}, "postgresql+asyncpg://app:own@db.invalid/app"),
            (
                {"username": "ops", "password": Secret("own")},
                "postgresql+asyncpg://ops:own@db.invalid/app",
            ),
        ],
        ids=["url-credentials", "username-wins", "password-wins", "both-win"],
    )
    async def test_explicit_credentials_win_over_the_url(
        self, credentials: dict[str, Any], expected: str
    ) -> None:
        database = make(DatabaseConfig, url=Dsn(_POSTGRES), **credentials)
        engine = make(StoreEngine, database=database).create()

        url = engine.url.render_as_string(hide_password=False)
        await engine.dispose()
        assert url == expected

    @pytest.mark.parametrize(
        ("section", "expected"),
        [
            ({"connect_args": RedactedMap({"ssl": "require"})}, {"ssl": "require"}),
            ({"connect_timeout": 3, "read_timeout": 7}, {"timeout": 3, "command_timeout": 7}),
        ],
        ids=["connect-args", "asyncpg-timeouts"],
    )
    async def test_the_client_options_reach_the_driver(
        self, section: dict[str, Any], expected: dict[str, Any]
    ) -> None:
        database = make(DatabaseConfig, url=Dsn(_POSTGRES), **section)
        engine = make(StoreEngine, database=database).create()

        received = await _driver_arguments(engine)

        assert expected.items() <= received.items()

    @pytest.mark.parametrize("flag", ["echo", "hide_parameters"], ids=["echo", "hide-parameters"])
    async def test_a_section_flag_reaches_the_engine(self, flag: str) -> None:
        database = make(DatabaseConfig, url=Dsn(_POSTGRES), **{flag: True})
        engine = make(StoreEngine, database=database).create()

        value = getattr(engine.sync_engine, flag)
        await engine.dispose()
        assert value is True

    async def test_a_connection_runs_at_the_section_s_level(self) -> None:
        database = make(DatabaseConfig, isolation_level=IsolationLevel.READ_UNCOMMITTED)
        engine = make(StoreEngine, database=database).create()

        async with engine.connect() as connection:
            level = await connection.get_isolation_level()
        await engine.dispose()
        assert level == "READ UNCOMMITTED"

    @pytest.mark.parametrize(
        ("keyword", "value"),
        [("connect_args", {}), ("echo", True), ("hide_parameters", True)],
        ids=["connect-args", "echo", "hide-parameters"],
    )
    def test_a_keyword_the_section_decides_is_refused(self, keyword: str, value: object) -> None:
        with pytest.raises(TypeError, match=keyword):
            make(StoreEngine, database=make(DatabaseConfig, url=Dsn(_POSTGRES))).create(
                poolclass=NullPool, **{keyword: value}
            )

    @pytest.mark.parametrize(
        "keywords",
        [
            {"isolation_level": "AUTOCOMMIT"},
            {"execution_options": {"isolation_level": "AUTOCOMMIT"}},
        ],
        ids=["isolation-level", "execution-isolation"],
    )
    def test_an_isolation_keyword_is_refused(self, keywords: dict[str, Any]) -> None:
        with pytest.raises(TypeError, match="isolation_level is the store section's"):
            make(StoreEngine, database=make(DatabaseConfig)).create(**keywords)

    async def test_execution_options_of_none_are_accepted(self) -> None:
        engine = make(StoreEngine, database=make(DatabaseConfig)).create(execution_options=None)

        await engine.dispose()
        assert engine.sync_engine.get_execution_options() == {}


class TestStoreEngineConnect:
    async def test_it_connects_through_a_null_pool(self) -> None:
        async with make(StoreEngine, database=make(DatabaseConfig)).connect() as connection:
            assert isinstance(connection.engine.pool, NullPool)

    async def test_it_disposes_its_engine_once_on_exit(self) -> None:
        disposed: list[bool] = []

        async with make(StoreEngine, database=make(DatabaseConfig)).connect() as connection:
            event.listen(
                connection.engine.sync_engine,
                "engine_disposed",
                lambda _engine: disposed.append(True),
            )
            assert not disposed

        assert disposed == [True]
