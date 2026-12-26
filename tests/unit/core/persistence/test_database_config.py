"""The single relational store section: decoding, validation and pool resolution."""

from __future__ import annotations

from typing import Any

import pytest

from loom.core.config import ConfigContext, ConfigError
from loom.core.connections import AwsClientConfig
from loom.core.errors import InvalidValue
from loom.core.model.redaction import Dsn, RedactedMap, Secret
from loom.core.stores.catalog import DEFAULT_STORE
from loom.core.stores.database import (
    DatabaseConfig,
    IsolationLevel,
    PoolConfig,
    decode_database_config,
)
from loom.core.stores.profile import (
    LAMBDA_PROFILE,
    SERVER_PROFILE,
    WORKER_PROFILE,
    PoolDefaults,
)
from loom.testing import make
from tests.helpers.store_plugins import NO_PLUGIN

_URL = "postgresql+asyncpg://app@db/app"
_IAM = make(AwsClientConfig)


class TestDatabaseConfig:
    def test_the_contract_section_decodes(self) -> None:
        config = decode_database_config(
            {
                "url": _URL,
                "echo": False,
                "connect_args": {"command_timeout": 5},
                "pool": {
                    "size": 5,
                    "max_overflow": 5,
                    "timeout": 10,
                    "recycle": 1800,
                    "pre_ping": True,
                },
                "schema": {"mode": "external"},
            },
            path="database",
            environment=None,
        )

        assert config == DatabaseConfig(
            url=Dsn(_URL),
            echo=False,
            connect_args=RedactedMap({"command_timeout": 5}),
            pool=make(PoolConfig, size=5, max_overflow=5, timeout=10, recycle=1800, pre_ping=True),
            schema=config.schema,
        )
        assert config.schema.mode == "external"

    def test_with_url_keeps_every_key_and_clears_the_credentials(self) -> None:
        config = DatabaseConfig(
            url=Dsn(_URL),
            username="app",
            password=Secret("p"),
            connect_timeout=3,
            isolation_level=IsolationLevel.SERIALIZABLE,
        )

        moved = config.with_url("postgresql+asyncpg://migrator:m@db/app")

        assert moved == DatabaseConfig(
            url=Dsn("postgresql+asyncpg://migrator:m@db/app"),
            connect_timeout=3,
            isolation_level=IsolationLevel.SERIALIZABLE,
        )

    def test_with_url_refuses_a_url_the_kept_timeouts_do_not_fit(self) -> None:
        config = DatabaseConfig(url=Dsn(_URL), connect_timeout=3)

        with pytest.raises(InvalidValue, match="connect_timeout applies"):
            config.with_url("sqlite+aiosqlite:///:memory:")

    @pytest.mark.parametrize(
        ("url", "backend"),
        [
            ("postgresql+asyncpg://app@db/app", "postgresql"),
            ("sqlite+aiosqlite:///:memory:", "sqlite"),
            ("postgresql://app@db/app", "postgresql"),
        ],
        ids=["postgresql+asyncpg", "sqlite+aiosqlite", "no-driver"],
    )
    def test_the_backend_name_is_the_url_scheme_without_its_driver(
        self, url: str, backend: str
    ) -> None:
        assert DatabaseConfig(url=Dsn(url)).backend_name == backend

    def test_an_absent_pool_declares_nothing(self) -> None:
        config = decode_database_config({"url": _URL}, path="database", environment=None)

        assert config.pool == make(PoolConfig)
        assert config.connect_args == {}

    def test_an_unknown_pool_key_is_refused_naming_it(self) -> None:
        with pytest.raises(ConfigError, match="sise"):
            decode_database_config(
                {"url": _URL, "pool": {"sise": 2}}, path="database", environment=None
            )

    def test_a_key_outside_the_contract_is_refused_naming_it(self) -> None:
        config = decode_database_config(
            {"url": _URL, "schema": {"mode": "external", "database_users": {}}},
            path="stores.default",
            environment=None,
        )

        assert config.schema.mode == "external"
        with pytest.raises(ConfigError, match="orders"):
            decode_database_config(
                {"url": _URL, "orders": {}}, path="stores.default", environment=None
            )

    @pytest.mark.parametrize(
        ("pool", "named"),
        [
            ({"size": 0}, "size"),
            ({"max_overflow": -1}, "max_overflow"),
            ({"timeout": 0}, "timeout"),
            ({"recycle": 0}, "recycle"),
        ],
    )
    def test_a_pool_value_out_of_range_is_refused_naming_it(
        self, pool: dict[str, int], named: str
    ) -> None:
        with pytest.raises(ConfigError, match=named):
            decode_database_config({"url": _URL, "pool": pool}, path="database", environment=None)

    def test_an_empty_url_is_refused(self) -> None:
        with pytest.raises(ConfigError, match=r"'database'.*url must not be empty"):
            decode_database_config({"url": "  "}, path="database", environment=None)

    @pytest.mark.parametrize(
        ("retired", "replacement"),
        [
            ("pool_pre_ping", "database.pool.pre_ping"),
            ("pool_size", "database.pool.size"),
            ("max_overflow", "database.pool.max_overflow"),
            ("pool_timeout", "database.pool.timeout"),
            ("pool_recycle", "database.pool.recycle"),
        ],
    )
    def test_a_retired_flat_key_names_its_replacement(self, retired: str, replacement: str) -> None:
        with pytest.raises(ConfigError, match=replacement.replace(".", r"\.")):
            decode_database_config({"url": _URL, retired: 1}, path="database", environment=None)

    def test_the_replacement_is_named_under_the_section_it_was_read_from(self) -> None:
        with pytest.raises(ConfigError, match=r"database\.orders\.pool\.size"):
            decode_database_config(
                {"url": _URL, "pool_size": 3}, path="database.orders", environment=None
            )

    def test_declared_pool_keys_win_one_by_one_over_the_profile(self) -> None:
        resolved = make(PoolConfig, size=1).resolve(SERVER_PROFILE)

        assert resolved == make(
            PoolDefaults, size=1, max_overflow=5, timeout_s=10, recycle_s=1800, pre_ping=True
        )

    def test_an_empty_pool_takes_every_value_from_the_profile(self) -> None:
        assert make(PoolConfig).resolve(WORKER_PROFILE) == WORKER_PROFILE.pool

    def test_the_lambda_profile_holds_one_connection_and_no_overflow(self) -> None:
        resolved = make(PoolConfig).resolve(LAMBDA_PROFILE)

        assert (resolved.size, resolved.max_overflow) == (1, 0)

    def test_a_fully_declared_pool_ignores_the_profile(self) -> None:
        pool = make(PoolConfig, size=3, max_overflow=1, timeout=2, recycle=60, pre_ping=False)

        assert pool.resolve(SERVER_PROFILE) == pool.resolve(WORKER_PROFILE)

    def test_load_reads_the_section_from_the_context(self) -> None:
        ctx = ConfigContext.from_dict(
            {"stores": {"default": {"backend": "sqlalchemy", "url": _URL, "pool": {"size": 4}}}}
        )

        assert DatabaseConfig.load(ctx, DEFAULT_STORE).pool.size == 4

    def test_load_resolves_the_store_plugins_from_the_given_entry_points(self) -> None:
        ctx = ConfigContext.from_dict({"stores": {"default": {"backend": "sqlalchemy"}}})

        with pytest.raises(ConfigError) as error:
            DatabaseConfig.load(ctx, DEFAULT_STORE, installed=NO_PLUGIN)

        assert str(error.value) == (
            "stores.default.backend: Unknown store plugin 'sqlalchemy'. "
            "No store plugins are registered. Connection-only stores: clickhouse, s3."
        )

    def test_load_reports_retired_keys_from_the_context_too(self) -> None:
        ctx = ConfigContext.from_dict(
            {"stores": {"default": {"backend": "sqlalchemy", "url": _URL, "pool_size": 4}}}
        )

        with pytest.raises(ConfigError) as error:
            DatabaseConfig.load(ctx, DEFAULT_STORE)

        assert (
            str(error.value) == "stores.default.pool_size was removed; use stores.default.pool.size"
        )


class TestRdsIam:
    @pytest.mark.parametrize(
        ("section", "message"),
        [
            pytest.param({"password": Secret("p")}, "remove password", id="password-key"),
            pytest.param(
                {"url": Dsn("postgresql+asyncpg://app:p@db/app")},
                "remove password",
                id="password-in-url",
            ),
            pytest.param(
                {"url": Dsn(f"{_URL}?password=p")}, "remove password", id="password-in-query"
            ),
            pytest.param(
                {"url": Dsn("postgresql+asyncpg://db/app")}, "database user", id="no-username"
            ),
            pytest.param({"url": Dsn("postgresql://app@db/app")}, "URLs only", id="not-asyncpg"),
            pytest.param(
                {"connect_args": RedactedMap({"ssl": "require"})}, "remove ssl", id="connect-args"
            ),
            pytest.param({"url": Dsn(f"{_URL}?sslmode=require")}, "remove sslmode", id="query"),
            pytest.param(
                {"connect_args": RedactedMap({"port": 6543})}, "remove port", id="address"
            ),
            pytest.param({"url": Dsn(f"{_URL}?sslrootcert=ca")}, "remove sslrootcert", id="ca"),
            pytest.param({"connect_args": RedactedMap({"dsn": "x"})}, "remove dsn", id="dsn"),
        ],
    )
    def test_a_login_the_token_does_not_go_with_is_refused(
        self, section: dict[str, Any], message: str
    ) -> None:
        with pytest.raises(InvalidValue, match=f"rds_iam .*{message}"):
            make(DatabaseConfig, **{"url": Dsn(_URL), "rds_iam": _IAM, **section})

    def test_another_login_of_the_store_uses_a_token_too(self) -> None:
        config = make(DatabaseConfig, url=Dsn(_URL), rds_iam=_IAM)

        moved = config.with_url("postgresql+asyncpg://migrator@db/app")

        assert moved.rds_iam == _IAM

    def test_another_login_with_a_password_is_refused(self) -> None:
        config = make(DatabaseConfig, url=Dsn(_URL), rds_iam=_IAM)

        with pytest.raises(InvalidValue, match="remove password"):
            config.with_url("postgresql+asyncpg://migrator:m@db/app")

    @pytest.mark.parametrize(
        ("written", "region"),
        [({}, "eu-west-1"), ({"region": "eu-south-2"}, "eu-south-2")],
        ids=["inherited", "overridden"],
    )
    def test_the_keys_it_does_not_set_come_from_the_aws_section(
        self, written: dict[str, str], region: str
    ) -> None:
        store = {"backend": "sqlalchemy", "url": _URL, "rds_iam": written}
        ctx = ConfigContext.from_dict(
            {"aws": {"region": "eu-west-1"}, "stores": {"default": store}}
        )

        assert DatabaseConfig.load(ctx, DEFAULT_STORE).rds_iam == make(
            AwsClientConfig, region=region
        )

    def test_a_store_without_it_does_not_read_the_aws_section(self) -> None:
        ctx = ConfigContext.from_dict(
            {
                "aws": {"region": "${oc.env:LOOM_TEST_UNSET_REGION}"},
                "stores": {"default": {"backend": "sqlalchemy", "url": _URL}},
            }
        )

        assert DatabaseConfig.load(ctx, DEFAULT_STORE).rds_iam is None


class TestIsolationLevel:
    @pytest.mark.parametrize(
        ("written", "level"),
        [
            ("SERIALIZABLE", IsolationLevel.SERIALIZABLE),
            ("REPEATABLE READ", IsolationLevel.REPEATABLE_READ),
            ("READ COMMITTED", IsolationLevel.READ_COMMITTED),
            ("READ UNCOMMITTED", IsolationLevel.READ_UNCOMMITTED),
        ],
        ids=["serializable", "repeatable-read", "read-committed", "read-uncommitted"],
    )
    def test_an_ansi_level_decodes_to_its_member(self, written: str, level: IsolationLevel) -> None:
        config = decode_database_config(
            {"url": _URL, "isolation_level": written}, path="stores.default", environment=None
        )

        assert config.isolation_level is level

    def test_a_level_written_as_text_is_held_as_its_member(self) -> None:
        config = make(DatabaseConfig, isolation_level="READ COMMITTED")

        assert config.isolation_level is IsolationLevel.READ_COMMITTED

    @pytest.mark.parametrize(
        "written",
        ["read committed", "SNAPSHOT", "AUTOCOMMIT"],
        ids=["lowercase", "unknown", "autocommit"],
    )
    def test_a_level_loom_does_not_accept_is_refused_when_decoded(self, written: str) -> None:
        with pytest.raises(ConfigError, match="isolation_level"):
            decode_database_config(
                {"url": _URL, "isolation_level": written}, path="stores.default", environment=None
            )

    @pytest.mark.parametrize(
        "written",
        ["AUTOCOMMIT", "autocommit", "banana"],
        ids=["autocommit", "lowercase-autocommit", "unknown"],
    )
    def test_a_level_loom_does_not_accept_is_refused_at_construction(self, written: str) -> None:
        with pytest.raises(InvalidValue, match="isolation_level .* is not one of SERIALIZABLE"):
            make(DatabaseConfig, isolation_level=written)

    @pytest.mark.parametrize(
        ("written", "explains_autocommit"),
        [("autocommit", True), ("banana", False)],
        ids=["autocommit", "unknown"],
    )
    def test_only_an_autocommit_refusal_says_sessions_are_transactional(
        self, written: str, explains_autocommit: bool
    ) -> None:
        with pytest.raises(InvalidValue) as refused:
            make(DatabaseConfig, isolation_level=written)

        assert ("transactional" in str(refused.value)) is explains_autocommit
