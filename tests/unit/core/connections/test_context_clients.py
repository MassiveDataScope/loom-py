"""What a context declares on its connection reaches the driver client it builds.

Before one builder per engine existed, credentials and bounds reached the
driver only from the API; the ETL and the streaming sinks dropped them.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from typing import Any
from unittest.mock import MagicMock

import polars as pl
import pytest

from loom.connections.aws import AwsClients
from loom.core.connections import AwsClientConfig, ClickHouseConnection
from loom.core.errors import InvalidUse
from loom.core.model.redaction import Dsn, Secret
from loom.etl.declarative.target._clickhouse import ClickHouseTableSpec
from loom.etl.engines.polars.targets._clickhouse import ClickHouseTargetWriter
from tests.helpers.aws import OTHER_REGION

_CONNECTION = ClickHouseConnection(
    url=Dsn("clickhouse://h:8123/db"), username="etl", password=Secret("pw"), read_timeout=600
)


@pytest.fixture
def get_client(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    recorder = MagicMock()
    monkeypatch.setattr("clickhouse_connect.get_client", recorder)
    return recorder


def _driver_options(recorder: MagicMock) -> dict[str, Any]:
    return dict(recorder.call_args.kwargs)


class TestETLContextClients:
    @staticmethod
    def _write_one_row(writer: ClickHouseTargetWriter) -> None:
        writer.write(pl.DataFrame({"id": [1]}), ClickHouseTableSpec(table="t"), None)

    def test_the_etl_target_hands_credentials_and_bounds_to_the_driver(
        self, get_client: MagicMock
    ) -> None:
        self._write_one_row(ClickHouseTargetWriter(connection=_CONNECTION))

        assert _driver_options(get_client) == {
            "dsn": "clickhouse://h:8123/db",
            "username": "etl",
            "password": "pw",
            "send_receive_timeout": 600,
        }

    def test_the_etl_source_and_client_step_hand_over_the_same_connection(
        self,
        get_client: MagicMock,
    ) -> None:
        from loom.etl.engines.polars.sources._clickhouse import ClickHouseSourceReader
        from loom.etl.engines.polars.targets._clickhouse import ClickHouseClientExecutor

        ClickHouseSourceReader(connection=_CONNECTION).command(lambda _client: None)
        source = _driver_options(get_client)
        executor = ClickHouseClientExecutor(connection=_CONNECTION)
        executor.command(lambda _client: None)
        executor.command(lambda _client: None)

        assert get_client.call_count == 2, "each component opens one client and keeps it"
        assert source == _driver_options(get_client)
        assert (source["username"], source["password"]) == ("etl", "pw")

    def test_a_bare_dsn_is_a_connection_holding_only_that_dsn(self, get_client: MagicMock) -> None:
        self._write_one_row(ClickHouseTargetWriter("clickhouse://h:8123/db"))

        assert _driver_options(get_client) == {"dsn": "clickhouse://h:8123/db"}

    def test_a_component_refuses_a_dsn_and_a_connection_together(self) -> None:
        from loom.etl.engines.polars.targets._clickhouse import ClickHouseClientExecutor

        with pytest.raises(ValueError, match="'url' or 'connection', not both"):
            ClickHouseClientExecutor("clickhouse://h/db", connection=_CONNECTION)

    @pytest.mark.parametrize(
        "component",
        ["ClickHouseSourceReader", "ClickHouseTargetWriter", "ClickHouseClientExecutor"],
    )
    def test_a_component_without_a_connection_says_how_to_give_one(self, component: str) -> None:
        from loom.etl.declarative.source import FromClickHouse
        from loom.etl.engines.polars.sources._clickhouse import ClickHouseSourceReader
        from loom.etl.engines.polars.targets._clickhouse import (
            ClickHouseClientExecutor,
        )

        reader, executor = ClickHouseSourceReader(), ClickHouseClientExecutor()
        spec = FromClickHouse("t").unbounded()._to_spec("t")
        first_use: dict[str, Callable[[], object]] = {
            "ClickHouseSourceReader": lambda: reader.read(spec, None),
            "ClickHouseTargetWriter": lambda: self._write_one_row(ClickHouseTargetWriter()),
            "ClickHouseClientExecutor": lambda: executor.command(lambda _client: None),
        }

        with pytest.raises(InvalidUse) as raised:
            first_use[component]()

        assert str(raised.value) == (
            f"{component} has no ClickHouse connection. Configure storage.clickhouse, "
            "or pass 'url' or 'connection'."
        )

    def test_concurrent_first_uses_open_one_client(self, get_client: MagicMock) -> None:
        from loom.etl.engines.polars._clickhouse_connection import ClickHouseAccess

        def open_slowly(**_options: Any) -> object:
            time.sleep(0.05)
            return object()

        get_client.side_effect = open_slowly
        access = ClickHouseAccess(connection=_CONNECTION, owner="reader")
        with ThreadPoolExecutor(4) as pool:
            opened = list(pool.map(lambda _: access.open(), range(4)))

        assert get_client.call_count == 1
        assert all(client is opened[0] for client in opened)

    def test_a_given_client_wins_over_the_connection(self, get_client: MagicMock) -> None:
        from loom.etl.engines.polars._clickhouse_connection import ClickHouseAccess

        client = object()

        assert ClickHouseAccess(None, _CONNECTION, client, owner="reader").open() is client
        get_client.assert_not_called()


class TestStreamingSinkClients:
    def test_a_streaming_sink_hands_credentials_to_the_driver(self, get_client: MagicMock) -> None:
        import msgspec

        from loom.streaming.nodes._table._clickhouse import _ClickHouseTablePartition
        from loom.streaming.nodes._table.common import ClickHouseSinkConfig

        class _Row(msgspec.Struct):
            id: int

        settings = ClickHouseSinkConfig.from_config(
            {"table": "t", "insert_timeout": 5}, default_table="t", connection=_CONNECTION
        )
        _ClickHouseTablePartition(settings, _Row)

        options = _driver_options(get_client)
        assert (options["username"], options["password"]) == ("etl", "pw")
        # The connection declares a bound, so the sink's insert_timeout does not replace it.
        assert options["send_receive_timeout"] == 600
        assert "connect_timeout" not in options

    def test_a_sink_insert_timeout_bounds_a_connection_declaring_none(
        self, get_client: MagicMock
    ) -> None:
        import msgspec

        from loom.streaming.nodes._table._clickhouse import _ClickHouseTablePartition
        from loom.streaming.nodes._table.common import ClickHouseSinkConfig

        class _Row(msgspec.Struct):
            id: int

        settings = ClickHouseSinkConfig.from_config(
            {"table": "t", "insert_timeout": 0.5},
            default_table="t",
            connection=ClickHouseConnection(url=Dsn("clickhouse://h/db")),
        )
        _ClickHouseTablePartition(settings, _Row)

        options = _driver_options(get_client)
        # A sub-second timeout rounds up: a zero bound would mean "no timeout" to nobody.
        assert (options["connect_timeout"], options["send_receive_timeout"]) == (1, 1)


class TestETLDynamoDbClientBounds:
    def test_the_etl_dynamodb_client_takes_the_declared_bounds(self, mocked_aws: None) -> None:
        client = AwsClients().client(
            "dynamodb", AwsClientConfig(region=OTHER_REGION, read_timeout=9)
        )

        assert client.meta.service_model.service_name == "dynamodb"
        assert client.meta.region_name == OTHER_REGION
        assert client.meta.config.read_timeout == 9
