"""Shared fixtures for streaming compiler tests."""

from __future__ import annotations

from typing import Any, Protocol, cast

import pytest

from loom.core.config import ConfigContext
from loom.streaming import (
    FromTopic,
    IntoSink,
    IntoTable,
    Process,
    Router,
    StreamFlow,
    TableEngine,
    msg,
)
from loom.streaming.nodes._table.config import TableSinkConfigs
from tests.helpers.persistence import catalog_of

from .cases import Order


class SinksAtSecrets(Protocol):
    def __call__(
        self, secrets: dict[str, str], sinks: dict[str, Any], stores: dict[str, Any] | None = None
    ) -> TableSinkConfigs: ...


@pytest.fixture
def sinks_at_secrets() -> SinksAtSecrets:
    """The sink configurations of a document whose ``secrets`` are ``value:`` secrets."""

    def build(
        secrets: dict[str, str], sinks: dict[str, Any], stores: dict[str, Any] | None = None
    ) -> TableSinkConfigs:
        ctx = ConfigContext.from_dict(
            {
                "secrets": {name: {"value": value} for name, value in secrets.items()},
                "stores": stores or {},
                "streaming": {"sinks": sinks},
            }
        )
        return TableSinkConfigs(ctx, catalog_of(ctx))

    return build


class OrderSinkOf(Protocol):
    def __call__(self, engine: TableEngine) -> IntoTable[Order]: ...


@pytest.fixture
def order_sink_of() -> OrderSinkOf:
    """The ``IntoTable`` sink ``s`` writing orders to the table ``orders`` with *engine*."""

    def build(engine: TableEngine) -> IntoTable[Order]:
        return IntoTable(payload=Order, table="orders", engine=engine, name="s")

    return build


class DeltaWrites:
    """The calls delta-rs's ``write_deltalake`` receives: table address and storage options."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, str] | None]] = []

    def __call__(self, table_or_uri: str, data: Any, **kwargs: Any) -> None:
        self.calls.append((table_or_uri, kwargs.get("storage_options")))


@pytest.fixture
def delta_writes(monkeypatch: pytest.MonkeyPatch) -> DeltaWrites:
    """Record the Delta sink's ``write_deltalake`` calls instead of writing a table."""
    delta = pytest.importorskip("loom.streaming.nodes._table._delta")
    writes = DeltaWrites()
    monkeypatch.setattr(delta, "write_deltalake", writes)
    return writes


class FlowWriting(Protocol):
    def __call__(self, *sinks: IntoSink[Any]) -> StreamFlow[Any, Any]: ...


@pytest.fixture
def flow_writing() -> FlowWriting:
    """A flow routing its orders to *sinks*, one route each."""

    def build(*sinks: IntoSink[Any]) -> StreamFlow[Any, Any]:
        routes = {str(index): Process(cast(Any, sink)) for index, sink in enumerate(sinks)}
        return StreamFlow(
            name="writes",
            source=FromTopic("in", payload=Order),
            process=Process(Router.by(msg.payload.order_id, routes=routes)),
        )

    return build
