"""Table sinks name a store of the catalog: ``clickhouse`` and ``sqlalchemy`` side by side."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any, cast

import pytest
import yaml
from omegaconf import DictConfig, OmegaConf

from loom.core.config import ConfigContext, ConfigError
from loom.core.environment import Environment
from loom.core.stores.database import DatabaseConfig
from loom.streaming import (
    FromTopic,
    IntoSink,
    IntoTable,
    IntoTopic,
    Process,
    Router,
    StreamFlow,
    TableEngine,
    msg,
)
from loom.streaming.compiler import CompilationError, StreamingErrorCode, compile_flow
from loom.streaming.nodes._table import ClickHouseSinkConfig
from loom.streaming.nodes._table.config import TableSinkConfigs
from tests.helpers.persistence import catalog_of, record_catalogs
from tests.helpers.store_plugins import NO_PLUGIN

from .cases import VAULT_SINKS, Order
from .conftest import FlowWriting, OrderSinkOf

_CLICKHOUSE_STORE = {"backend": "clickhouse", "url": "clickhouse://ch:8123/analytics"}
_SQLITE_STORE = {"backend": "sqlalchemy", "url": "sqlite+aiosqlite:///:memory:"}


def _context(stores: dict[str, Any], sink: dict[str, Any]) -> ConfigContext:
    return ConfigContext.from_dict({"stores": stores, "streaming": {"sinks": {"s": sink}}})


def _node(backend: TableEngine) -> IntoTable[Order]:
    return IntoTable(payload=Order, table="orders", engine=backend, name="s")


class TestStoreSinkCompilation:
    def test_a_clickhouse_sink_takes_its_connection_from_the_store_it_names(self) -> None:
        ctx = _context({"events": _CLICKHOUSE_STORE}, {"store": "events", "insert_timeout": 3})

        sink = (
            TableSinkConfigs(ctx, catalog_of(ctx)).clickhouse_of(_node(TableEngine.CLICKHOUSE)).sink
        )

        assert isinstance(sink, ClickHouseSinkConfig)
        assert str(sink.connection.url) == "clickhouse://ch:8123/analytics"
        assert (sink.table, sink.insert_timeout) == ("orders", 3.0)

    def test_a_clickhouse_sink_refuses_a_sqlalchemy_store(self) -> None:
        ctx = _context({"warehouse": _SQLITE_STORE}, {"store": "warehouse"})

        node = _node(TableEngine.CLICKHOUSE)
        catalog = catalog_of(ctx)
        configs = TableSinkConfigs(ctx, catalog)

        with pytest.raises(ConfigError, match=r"stores\.warehouse\.backend is 'sqlalchemy'"):
            configs.clickhouse_of(node)

    def test_a_sqlalchemy_sink_refuses_a_clickhouse_store(self) -> None:
        ctx = _context({"events": _CLICKHOUSE_STORE}, {"store": "events"})

        node = _node(TableEngine.SQLALCHEMY)
        catalog = catalog_of(ctx)
        configs = TableSinkConfigs(ctx, catalog)

        with pytest.raises(ConfigError, match=r"stores\.events\.backend is 'clickhouse'"):
            configs.sqlalchemy_of(node)

    def test_a_clickhouse_sink_names_the_renamed_database_key(self) -> None:
        ctx = _context({"events": _CLICKHOUSE_STORE}, {"database": "events"})

        node = _node(TableEngine.CLICKHOUSE)
        catalog = catalog_of(ctx)
        configs = TableSinkConfigs(ctx, catalog)

        with pytest.raises(ConfigError, match="'database' was renamed to 'store'"):
            configs.clickhouse_of(node)

    def test_a_flow_compiles_with_the_store_plugins_it_is_given(
        self, streaming_kafka_config_dict: dict[str, object]
    ) -> None:
        flow = StreamFlow(
            name="plain",
            source=FromTopic("in", payload=Order),
            process=Process(IntoTopic("out", payload=Order)),
        )
        config = {**streaming_kafka_config_dict, "stores": {"warehouse": _SQLITE_STORE}}

        with pytest.raises(ConfigError, match="Unknown store plugin 'sqlalchemy'"):
            compile_flow(flow, config=config, installed=NO_PLUGIN)

    def test_a_flow_with_a_clickhouse_and_a_sqlalchemy_sink_compiles_from_a_file(
        self, tmp_path: Path, streaming_kafka_config: DictConfig
    ) -> None:
        document = cast(dict[str, Any], OmegaConf.to_container(streaming_kafka_config))
        document["stores"] = {
            "events": _CLICKHOUSE_STORE,
            "warehouse": {**_SQLITE_STORE, "pool": {"pre_ping": True}},
        }
        document["streaming"] = {
            **document.get("streaming", {}),
            "sinks": {
                "clicks": {"store": "events", "table": "clicks"},
                "orders": {"store": "warehouse", "table": "orders", "chunk_size": 50},
            },
        }
        path = tmp_path / "base.yaml"
        path.write_text(yaml.safe_dump(document), encoding="utf-8")
        flow = StreamFlow(
            name="mixed_sinks",
            source=FromTopic("in", payload=Order),
            process=Process(
                Router.by(
                    msg.payload.order_id,
                    routes={
                        "a": Process(
                            cast(
                                Any,
                                IntoTable(
                                    payload=Order, engine=TableEngine.CLICKHOUSE, name="clicks"
                                ),
                            )
                        )
                    },
                    default=Process(
                        cast(
                            Any,
                            IntoTable(payload=Order, engine=TableEngine.SQLALCHEMY, name="orders"),
                        )
                    ),
                )
            ),
        )

        plan = compile_flow(
            flow, config=ConfigContext.for_application(str(path), environment=Environment.TEST)
        )

        sinks = list(plan.terminal_storage_sinks.values())
        assert {type(sink.config).__name__ for sink in sinks} == {
            "ClickHouseSinkConfig",
            "SqlAlchemySinkConfig",
        }
        databases = [sink.database_config for sink in sinks if sink.database_config is not None]
        assert [type(database) for database in databases] == [DatabaseConfig]
        assert databases[0].pool.pre_ping is True

    def test_a_flow_with_three_sinks_over_two_stores_loads_the_catalog_once(
        self, streaming_kafka_config: DictConfig, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        document = cast(dict[str, Any], OmegaConf.to_container(streaming_kafka_config))
        document["stores"] = {"events": _CLICKHOUSE_STORE, "warehouse": _SQLITE_STORE}
        document["streaming"] = {
            **document.get("streaming", {}),
            "sinks": {
                "clicks": {"store": "events", "table": "clicks"},
                "orders": {"store": "warehouse", "table": "orders"},
                "refunds": {"store": "warehouse", "table": "refunds"},
            },
        }

        def sink(backend: TableEngine, name: str) -> Process[Order, Any]:
            return Process(cast(Any, IntoTable(payload=Order, engine=backend, name=name)))

        flow = StreamFlow(
            name="three_sinks",
            source=FromTopic("in", payload=Order),
            process=Process(
                Router.by(
                    msg.payload.order_id,
                    routes={
                        "a": sink(TableEngine.CLICKHOUSE, "clicks"),
                        "b": sink(TableEngine.SQLALCHEMY, "refunds"),
                    },
                    default=sink(TableEngine.SQLALCHEMY, "orders"),
                )
            ),
        )
        catalogs = record_catalogs(monkeypatch)

        plan = compile_flow(flow, config=ConfigContext.from_dict(document))

        assert len(plan.terminal_storage_sinks) == 3
        assert len(catalogs) == 1

    @pytest.mark.parametrize(
        ("stores", "message"),
        [
            ({}, r"needs stores\.events, which is not declared"),
            ({"events": _SQLITE_STORE}, r"stores\.events\.backend is 'sqlalchemy'"),
        ],
        ids=["undeclared", "wrong-backend"],
    )
    def test_a_sink_naming_a_store_it_cannot_use_is_a_compile_issue(
        self, streaming_kafka_config: DictConfig, stores: dict[str, Any], message: str
    ) -> None:
        document = cast(dict[str, Any], OmegaConf.to_container(streaming_kafka_config))
        document["stores"] = stores
        document["streaming"] = {
            **document.get("streaming", {}),
            "sinks": {"s": {"store": "events"}},
        }
        flow = StreamFlow(
            name="one_sink",
            source=FromTopic("in", payload=Order),
            process=Process(cast(Any, _node(TableEngine.CLICKHOUSE))),
        )

        config = ConfigContext.from_dict(document)
        with pytest.raises(CompilationError) as caught:
            compile_flow(flow, config=config)

        (issue,) = caught.value.issues
        assert issue.code is StreamingErrorCode.SINK_CONFIG_INVALID
        assert re.search(message, issue.message)


class TestEncryptedPayload:
    @pytest.mark.parametrize(
        "sink", VAULT_SINKS, ids=[*(str(engine) for engine in TableEngine), "other-sink"]
    )
    def test_a_payload_with_encrypted_columns_is_refused(
        self,
        flow_writing: FlowWriting,
        streaming_kafka_config_dict: dict[str, object],
        sink: IntoSink[Any],
    ) -> None:
        flow = flow_writing(sink)

        with pytest.raises(
            CompilationError,
            match=r"sink 's': payload \w+ holds encrypted AcmeSealedAccount\.iban",
        ):
            compile_flow(flow, config=streaming_kafka_config_dict)

    def test_a_sink_sharing_its_name_with_a_plain_one_is_refused(
        self,
        flow_writing: FlowWriting,
        order_sink_of: OrderSinkOf,
        streaming_kafka_config_dict: dict[str, object],
    ) -> None:
        flow = flow_writing(order_sink_of(TableEngine.SQLALCHEMY), VAULT_SINKS[0])

        with pytest.raises(CompilationError, match="holds encrypted AcmeSealedAccount"):
            compile_flow(flow, config=streaming_kafka_config_dict)
