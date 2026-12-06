from __future__ import annotations

from collections.abc import Callable, Iterator
from typing import Any, NoReturn

import pytest

from loom.core.di.container import LoomContainer
from loom.core.model import LoomStruct
from loom.core.stores.catalog import DEFAULT_STORE
from loom.stores.dynamodb.registry import build_dynamodb_repository_registration_module
from loom.stores.dynamodb.repository import DynamoDBRepository
from tests.helpers.aws import moto_client
from tests.helpers.dynamodb import MotoTable

from .doubles import Product, RegistryContainer


@pytest.fixture
def product_model() -> type[Product]:
    return Product


@pytest.fixture
def products_table(mocked_aws: None) -> MotoTable:
    """The ``products`` table of the moto account."""
    return MotoTable.create(moto_client("dynamodb"), "products")


@pytest.fixture
def transactions(products_table: MotoTable) -> Iterator[list[int]]:
    """The size of every transaction committed on ``products`` during the test, in order."""
    with products_table.record_transactions() as sizes:
        yield sizes


@pytest.fixture
def record_calls() -> Iterator[Callable[[Any], list[tuple[str, dict[str, Any]]]]]:
    registered = []

    def watch(client: Any) -> list[tuple[str, dict[str, Any]]]:
        calls: list[tuple[str, dict[str, Any]]] = []

        def capture(params: dict[str, Any], model: Any, **_: Any) -> None:
            calls.append((model.name, dict(params)))

        event = "before-parameter-build.dynamodb"
        client.meta.events.register(event, capture)
        registered.append((client, event, capture))
        return calls

    yield watch
    for client, event, capture in registered:
        client.meta.events.unregister(event, capture)


@pytest.fixture
def refusing_client(mocked_aws: None) -> Iterator[Any]:
    """The shared DynamoDB client with every call failing the test until the test ends."""

    def refuse(model: Any, params: Any, **_: Any) -> NoReturn:
        raise AssertionError(f"{model.name} was called with {params}")

    client = moto_client("dynamodb")
    client.meta.events.register("before-call", refuse)
    try:
        yield client
    finally:
        client.meta.events.unregister("before-call", refuse)


@pytest.fixture
def registry_container(products_table: MotoTable) -> RegistryContainer:
    def build(logical_models: tuple[type[LoomStruct], ...] = ()) -> LoomContainer:
        container = LoomContainer()
        build_dynamodb_repository_registration_module(
            products_table.client,
            "products",
            (Product,),
            store=DEFAULT_STORE,
            repository_type=DynamoDBRepository,
            logical_models=logical_models,
        )(container)
        return container

    return build
