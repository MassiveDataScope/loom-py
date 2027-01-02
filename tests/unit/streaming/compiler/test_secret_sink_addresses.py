"""Table sinks whose address is ``${secrets:<name>}``: the driver receives the address."""

from __future__ import annotations

import pytest
from sqlalchemy.exc import ArgumentError

from loom.core.config import ConfigError
from loom.core.stores.catalog import DEFAULT_STORE
from loom.core.stores.profile import STREAMING_PROFILE
from loom.stores.sqlalchemy.session_manager import SessionManager
from loom.streaming import TableEngine
from tests.unit.streaming.doubles import Order

from .conftest import DeltaWrites, OrderSinkOf, SinksAtSecrets

_LAKE = "s3://lake/orders"
_POSTGRES = "postgresql+asyncpg://app:secret@db.invalid/app"


class TestSinkAddressHeldAsSecret:
    def test_delta_writes_to_the_uri_and_options_its_secrets_hold(
        self,
        sinks_at_secrets: SinksAtSecrets,
        order_sink_of: OrderSinkOf,
        delta_writes: DeltaWrites,
    ) -> None:
        sinks = sinks_at_secrets(
            {"lake": _LAKE, "key": "AKIA-SAMPLE"},
            {
                "s": {
                    "uri": "${secrets:lake}",
                    "storage_options": {"aws_secret_access_key": "${secrets:key}"},
                }
            },
        )
        node = order_sink_of(TableEngine.DELTA)
        partition = node.build_partition(sinks.delta_of(node).sink)

        partition.write_batch([Order(order_id="o-1")])
        partition.flush()
        partition.close()

        assert delta_writes.calls == [(_LAKE, {"aws_secret_access_key": "AKIA-SAMPLE"})]

    async def test_an_inline_sqlalchemy_sink_dials_the_address_its_secret_holds(
        self, sinks_at_secrets: SinksAtSecrets, order_sink_of: OrderSinkOf
    ) -> None:
        sinks = sinks_at_secrets({"db": _POSTGRES}, {"s": {"url": "${secrets:db}"}})
        resolved = sinks.sqlalchemy_of(order_sink_of(TableEngine.SQLALCHEMY))

        manager = SessionManager.build(resolved.database, STREAMING_PROFILE, database=DEFAULT_STORE)

        try:
            assert manager.engine.url.render_as_string(hide_password=False) == _POSTGRES
        finally:
            await manager.close()

    def test_an_unparsable_secret_address_stays_out_of_the_error(
        self, sinks_at_secrets: SinksAtSecrets, order_sink_of: OrderSinkOf
    ) -> None:
        canary = "not-an-address-CANARY"
        sinks = sinks_at_secrets({"db": canary}, {"s": {"url": "${secrets:db}"}})
        resolved = sinks.sqlalchemy_of(order_sink_of(TableEngine.SQLALCHEMY))

        with pytest.raises(ArgumentError) as raised:
            SessionManager.build(resolved.database, STREAMING_PROFILE, database=DEFAULT_STORE)

        chain: list[BaseException] = []
        error: BaseException | None = raised.value
        while error is not None and error not in chain:
            chain.append(error)
            error = error.__cause__ or error.__context__
        assert all(canary not in f"{error!s} {error!r}" for error in chain)

    def test_a_clickhouse_sink_refuses_a_store_whose_secret_is_another_engine(
        self, sinks_at_secrets: SinksAtSecrets, order_sink_of: OrderSinkOf
    ) -> None:
        sinks = sinks_at_secrets(
            {"db": _POSTGRES},
            {"s": {"store": "events"}},
            stores={"events": {"backend": "clickhouse", "url": "${secrets:db}"}},
        )

        order_sink = order_sink_of(TableEngine.CLICKHOUSE)

        with pytest.raises(ConfigError, match="holds a database of another engine"):
            sinks.clickhouse_of(order_sink)
