"""Async engine creation and connections for a relational store."""

from __future__ import annotations

import threading
from typing import Any

import pytest
from sqlalchemy import event
from sqlalchemy.pool import NullPool

from loom.core.connections import AwsClientConfig
from loom.core.model.redaction import Dsn, RedactedMap, Secret
from loom.core.stores.database import DatabaseConfig, IsolationLevel
from loom.stores.sqlalchemy import StoreEngine
from loom.testing import make
from tests.helpers.rds import FakeRdsSigner

from .conftest import DriverArguments

_POSTGRES = "postgresql+asyncpg://app:secret@db.invalid/app"
_NO_PASSWORD = "postgresql+asyncpg://app@db.invalid/app"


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
        self,
        driver_arguments: DriverArguments,
        section: dict[str, Any],
        expected: dict[str, Any],
    ) -> None:
        database = make(DatabaseConfig, url=Dsn(_POSTGRES), **section)

        received = await driver_arguments(make(StoreEngine, database=database).create())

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
        engine = make(StoreEngine, database=make(DatabaseConfig, url=Dsn(_POSTGRES)))

        with pytest.raises(TypeError, match=keyword):
            engine.create(poolclass=NullPool, **{keyword: value})

    @pytest.mark.parametrize(
        "keywords",
        [
            {"isolation_level": "AUTOCOMMIT"},
            {"execution_options": {"isolation_level": "AUTOCOMMIT"}},
        ],
        ids=["isolation-level", "execution-isolation"],
    )
    def test_an_isolation_keyword_is_refused(self, keywords: dict[str, Any]) -> None:
        engine = make(StoreEngine, database=make(DatabaseConfig))

        with pytest.raises(TypeError, match="isolation_level is the store section's"):
            engine.create(**keywords)

    async def test_execution_options_of_none_are_accepted(self) -> None:
        engine = make(StoreEngine, database=make(DatabaseConfig)).create(execution_options=None)

        await engine.dispose()
        assert engine.sync_engine.get_execution_options() == {}


class TestStoreEngineRdsIam:
    async def test_the_driver_verifies_the_server_and_asks_for_a_token_per_connection(
        self, driver_arguments: DriverArguments, rds_signer: FakeRdsSigner
    ) -> None:
        database = make(
            DatabaseConfig,
            url=Dsn(_NO_PASSWORD),
            username="ops",
            rds_iam=make(AwsClientConfig),
        )

        received = await driver_arguments(make(StoreEngine, database=database).create())
        passwords = [await received["password"](), await received["password"]()]

        assert (received["port"], received["ssl"], passwords, rds_signer.requests) == (
            5432,
            "verify-full",
            ["token-1", "token-1"],
            [{"DBHostname": "db.invalid", "Port": 5432, "DBUsername": "ops"}],
        )

    async def test_signing_does_not_block_the_event_loop(
        self, driver_arguments: DriverArguments, rds_signer: FakeRdsSigner
    ) -> None:
        database = make(DatabaseConfig, url=Dsn(_NO_PASSWORD), rds_iam=make(AwsClientConfig))
        received = await driver_arguments(make(StoreEngine, database=database).create())

        await received["password"]()

        assert threading.get_ident() not in rds_signer.threads

    async def test_the_engine_url_holds_no_password(self) -> None:
        database = make(
            DatabaseConfig,
            url=Dsn(_NO_PASSWORD),
            rds_iam=make(AwsClientConfig),
        )

        engine = make(StoreEngine, database=database).create()

        await engine.dispose()
        assert engine.url.password is None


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
