"""Which keys a SQLAlchemy table sink section reads."""

from __future__ import annotations

import pytest

from loom.core.config import ConfigContext, ConfigError
from loom.core.model import LoomStruct
from loom.core.stores.database import PoolConfig
from loom.streaming.nodes._table import IntoTable, SqlAlchemySinkConfig
from loom.streaming.nodes._table.config import ResolvedSqlAlchemyTableConfig, TableSinkConfigs
from tests.helpers.persistence import catalog_of


class AcmeSinkRow(LoomStruct):
    id: int


def _resolve(config: dict[str, object]) -> ResolvedSqlAlchemyTableConfig:
    node = IntoTable(payload=AcmeSinkRow, table="orders", name="orders_sink")
    ctx = ConfigContext.from_dict(config)
    return TableSinkConfigs(ctx, catalog_of(ctx)).sqlalchemy_of(node)


class TestSqlAlchemySinkConfig:
    def test_an_inline_url_sink_accepts_the_database_keys(self) -> None:
        config = SqlAlchemySinkConfig.from_config(
            {"url": "sqlite+aiosqlite:///:memory:", "pool": {"size": 5}, "echo": False},
            default_table="orders",
        )

        assert config.url == "sqlite+aiosqlite:///:memory:"

    def test_an_inline_url_sink_accepts_the_standard_timeouts(self) -> None:
        resolved = _resolve(
            {
                "streaming": {
                    "sinks": {
                        "orders_sink": {
                            "url": "postgresql+asyncpg://h/db",
                            "connect_timeout": 3,
                            "read_timeout": 30,
                        }
                    }
                }
            }
        )

        assert resolved.database.client_options() == {"timeout": 3, "command_timeout": 30}

    @pytest.mark.parametrize("key", ["schema", "rds_iam"])
    def test_an_inline_url_sink_refuses_a_section_it_does_not_read(self, key: str) -> None:
        with pytest.raises(ValueError, match=f"unknown key '{key}'"):
            SqlAlchemySinkConfig.from_config(
                {"url": "sqlite+aiosqlite:///", key: {}}, default_table="orders"
            )

    def test_a_shared_database_sink_refuses_the_pool_it_does_not_read(self) -> None:
        with pytest.raises(ValueError, match="unknown key 'pool'"):
            SqlAlchemySinkConfig.from_config(
                {"store": "warehouse", "pool": {"size": 5}}, default_table="orders"
            )

    def test_an_inline_sink_reads_its_pool_through_the_database_contract(self) -> None:
        resolved = _resolve(
            {
                "streaming": {
                    "sinks": {"orders_sink": {"url": "sqlite+aiosqlite:///", "pool": {"size": 3}}}
                }
            }
        )

        assert resolved.database.pool == PoolConfig(size=3)

    def test_a_shared_database_reads_its_pool_through_the_database_contract(self) -> None:
        resolved = _resolve(
            {
                "stores": {
                    "warehouse": {
                        "backend": "sqlalchemy",
                        "url": "sqlite+aiosqlite:///",
                        "pool": {"size": 4},
                    }
                },
                "streaming": {"sinks": {"orders_sink": {"store": "warehouse"}}},
            }
        )

        assert resolved.database.pool == PoolConfig(size=4)

    def test_a_retired_flat_key_inline_names_its_replacement(self) -> None:
        with pytest.raises(ConfigError, match=r"streaming\.sinks\.orders_sink\.pool\.size"):
            _resolve(
                {
                    "streaming": {
                        "sinks": {"orders_sink": {"url": "sqlite+aiosqlite:///", "pool_size": 3}}
                    }
                }
            )

    def test_a_retired_flat_key_in_a_shared_database_names_its_replacement(self) -> None:
        with pytest.raises(ConfigError, match=r"stores\.warehouse\.pool\.size"):
            _resolve(
                {
                    "stores": {
                        "warehouse": {
                            "backend": "sqlalchemy",
                            "url": "sqlite+aiosqlite:///",
                            "pool_size": 4,
                        }
                    },
                    "streaming": {"sinks": {"orders_sink": {"store": "warehouse"}}},
                }
            )

    def test_a_relational_sink_refuses_a_store_of_another_backend(self) -> None:
        config = {
            "stores": {"events": {"backend": "mongo", "url": "mongodb://h", "database": "app"}},
            "streaming": {"sinks": {"orders_sink": {"store": "events"}}},
        }

        with pytest.raises(ConfigError, match=r"stores\.events\.backend is 'mongo'"):
            _resolve(config)

    def test_a_relational_sink_refuses_an_undeclared_store(self) -> None:
        config = {"streaming": {"sinks": {"orders_sink": {"store": "warehouse"}}}}

        with pytest.raises(
            ConfigError, match=r"'orders_sink' needs stores\.warehouse, which is not declared"
        ):
            _resolve(config)

    def test_a_relational_sink_names_the_renamed_database_key(self) -> None:
        config = {"streaming": {"sinks": {"orders_sink": {"database": "warehouse"}}}}

        with pytest.raises(ConfigError, match="'database' was renamed to 'store'"):
            _resolve(config)
