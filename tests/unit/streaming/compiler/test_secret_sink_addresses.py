"""Table sinks whose address is ``${secrets:<name>}``: the address is read from the secret."""

from __future__ import annotations

import pytest

from loom.core.config import ConfigError
from loom.core.model.redaction import reveal_for_driver
from loom.streaming import IntoTable, TableEngine

from .cases import Order
from .conftest import SinksAtSecrets

_LAKE = "s3://lake/orders"
_POSTGRES = "postgresql+asyncpg://app:secret@db.invalid/app"


def _node(engine: TableEngine) -> IntoTable[Order]:
    return IntoTable(payload=Order, table="orders", engine=engine, name="s")


class TestSinkAddressHeldAsSecret:
    def test_a_delta_sink_writes_to_the_uri_its_secret_holds(
        self, sinks_at_secrets: SinksAtSecrets
    ) -> None:
        sinks = sinks_at_secrets({"lake": _LAKE}, {"s": {"uri": "${secrets:lake}"}})

        sink = sinks.delta_of(_node(TableEngine.DELTA)).sink

        assert sink.uri.reveal() == _LAKE

    def test_a_delta_storage_option_held_as_secret_reaches_the_driver(
        self, sinks_at_secrets: SinksAtSecrets
    ) -> None:
        sinks = sinks_at_secrets(
            {"key": "AKIA-SAMPLE"},
            {"s": {"uri": _LAKE, "storage_options": {"aws_secret_access_key": "${secrets:key}"}}},
        )

        sink = sinks.delta_of(_node(TableEngine.DELTA)).sink

        assert reveal_for_driver(dict(sink.storage_options)) == {
            "aws_secret_access_key": "AKIA-SAMPLE"
        }

    def test_an_inline_sqlalchemy_sink_keeps_the_address_its_secret_holds(
        self, sinks_at_secrets: SinksAtSecrets
    ) -> None:
        sinks = sinks_at_secrets({"db": _POSTGRES}, {"s": {"url": "${secrets:db}"}})

        resolved = sinks.sqlalchemy_of(_node(TableEngine.SQLALCHEMY))

        assert resolved.sink.url is not None
        assert resolved.sink.url.reveal() == _POSTGRES

    def test_a_clickhouse_sink_refuses_a_store_whose_secret_is_another_engine(
        self, sinks_at_secrets: SinksAtSecrets
    ) -> None:
        sinks = sinks_at_secrets(
            {"db": _POSTGRES},
            {"s": {"store": "events"}},
            stores={"events": {"backend": "clickhouse", "url": "${secrets:db}"}},
        )

        with pytest.raises(ConfigError, match="holds a database of another engine"):
            sinks.clickhouse_of(_node(TableEngine.CLICKHOUSE))
