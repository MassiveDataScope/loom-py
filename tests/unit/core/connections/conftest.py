"""AWS client fixtures for the connections tests."""

from __future__ import annotations

import pytest

from loom.connections.aws import AwsClients
from loom.connections.aws._resolver_client import ResolverClient
from loom.testing import make
from tests.helpers.aws_island import FakeAwsIsland


class _PooledClient:
    """Holds a pooled connection from its first call until it is closed."""

    def __init__(self) -> None:
        self.connected = False
        self.closes = 0

    def call(self) -> None:
        self.connected = True

    def close(self) -> None:
        self.connected = False
        self.closes += 1


@pytest.fixture
def clients() -> AwsClients:
    return AwsClients()


@pytest.fixture
def pooled(monkeypatch: pytest.MonkeyPatch) -> FakeAwsIsland:
    return FakeAwsIsland(client=_PooledClient()).install(monkeypatch)


@pytest.fixture
def resolver_client(clients: AwsClients) -> ResolverClient:
    return make(
        ResolverClient, clients=clients, service="ssm", region="eu-west-3", resolver="SsmResolver"
    )
