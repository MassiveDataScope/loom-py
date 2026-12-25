from __future__ import annotations

import asyncio
from collections.abc import Callable, Iterator
from types import SimpleNamespace
from typing import Any, NoReturn
from uuid import UUID

import pytest

from loom.core.config import ConfigContext
from loom.core.di.container import LoomContainer
from loom.core.model import BaseModel, ColumnField, LoomStruct
from loom.core.stores import StoreWiring
from loom.core.stores.catalog import DEFAULT_STORE, StoreKey
from loom.core.stores.profile import SERVER_PROFILE
from loom.core.stores.uow.coordinator import OrderedCommits
from loom.core.stores.uow.scope import Frame, InvocationScope
from loom.stores.dynamodb.plugin import DynamoDBStorePlugin
from loom.stores.dynamodb.registry import DynamoDBRepositoryBuilder
from loom.stores.dynamodb.repository import DynamoDBRepository
from loom.stores.dynamodb.table import DynamoDBTable
from loom.stores.dynamodb.uow import DynamoDBUnitOfWorkFactory
from loom.testing import make
from tests.helpers.aws import REGION, moto_client
from tests.helpers.dynamodb import MotoTable
from tests.helpers.persistence import build_backend
from tests.unit.core.uow._coordinator_fakes import Factory, Ledger, PhasedStore

from .doubles import (
    AUDIT,
    Badge,
    ModelFactory,
    Product,
    RegistryContainer,
    RequestRow,
    WiringFactory,
    WriteCancellationExecutor,
)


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
def record_calls(badges: MotoTable) -> Iterator[list[tuple[str, dict[str, Any]]]]:
    """Record calls to the badge repository's DynamoDB client."""
    with badges.record_calls() as calls:
        yield calls


@pytest.fixture
def badges(mocked_aws: None) -> MotoTable:
    return MotoTable.create(moto_client("dynamodb"), "badges", key_type="S")


@pytest.fixture
def requests_table(mocked_aws: None) -> MotoTable:
    return MotoTable.create(
        moto_client("dynamodb"), "requests", key_type="S", key="pk", sort_key="sk"
    )


@pytest.fixture
def request_repository(
    requests_table: MotoTable,
) -> DynamoDBRepository[RequestRow, tuple[str, str]]:
    return DynamoDBRepository(requests_table.client, "requests", RequestRow)


@pytest.fixture
def model_of() -> ModelFactory:
    """A model ``AcmeRow`` whose primary key is *keys*, with *columns* besides."""

    def build(
        keys: dict[str, object],
        table: DynamoDBTable,
        *,
        default: Callable[[], object] | None = None,
        **columns: object,
    ) -> type[BaseModel]:
        options: dict[str, Any] = {} if default is None else {"default": default}
        declared: dict[str, Any] = {name: ColumnField(primary_key=True, **options) for name in keys}
        declared["__annotations__"] = {**keys, **columns}
        declared |= {"__tablename__": "rows", "__table__": table}
        return type(BaseModel)("AcmeRow", (BaseModel,), declared)

    return build


@pytest.fixture
def wiring_of() -> WiringFactory:
    """The wiring of a ``dynamodb`` default store holding *models* in *table*."""

    def build(models: tuple[type[BaseModel], ...] = (), *, table: str = "products") -> StoreWiring:
        store = {"backend": "dynamodb", "region": REGION, "table": table}
        ctx = ConfigContext.from_dict({"app": {"name": "demo"}, "stores": {"default": store}})
        return build_backend(DynamoDBStorePlugin(), ctx, models, SERVER_PROFILE)

    return build


@pytest.fixture
def runs_table(mocked_aws: None) -> MotoTable:
    return MotoTable.create(moto_client("dynamodb"), "runs", key_type="S", key="pk")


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
    def build(
        logical_models: tuple[type[LoomStruct], ...] = (), *, store: StoreKey = DEFAULT_STORE
    ) -> LoomContainer:
        container = LoomContainer()
        make(
            DynamoDBRepositoryBuilder,
            dynamo_client=products_table.client,
            table_name=products_table.name,
        ).registration_module(
            (Product,),
            store=store,
            repository_type=DynamoDBRepository,
            logical_models=logical_models,
        )(container)
        return container

    return build


@pytest.fixture
def product_repository(products_table: MotoTable) -> DynamoDBRepository[Product, int]:
    return DynamoDBRepository(products_table.client, "products", Product)


@pytest.fixture
def badge_repository(badges: MotoTable) -> DynamoDBRepository[Badge, UUID]:
    return DynamoDBRepository(badges.client, "badges", Badge)


@pytest.fixture
def recording_repository() -> tuple[DynamoDBRepository[Product, int], list[dict[str, Any]]]:
    calls: list[dict[str, Any]] = []
    client = SimpleNamespace(
        put_item=lambda **kwargs: calls.append(kwargs),
        transact_write_items=lambda **kwargs: calls.append(kwargs),
    )
    return DynamoDBRepository(client, "products", Product), calls


@pytest.fixture
def coordinator() -> OrderedCommits:
    return OrderedCommits(
        {DEFAULT_STORE: DynamoDBUnitOfWorkFactory(), AUDIT: DynamoDBUnitOfWorkFactory()}
    )


@pytest.fixture
def gated_write(
    products_table: MotoTable,
) -> Iterator[tuple[WriteCancellationExecutor, DynamoDBRepository[Product, int]]]:
    with WriteCancellationExecutor() as executor:
        repository: DynamoDBRepository[Product, int] = DynamoDBRepository(
            products_table.client, products_table.name, Product, executor=executor
        )
        try:
            yield executor, repository
        finally:
            executor.release()


@pytest.fixture
def cancellation_coordinator() -> tuple[OrderedCommits, PhasedStore]:
    peer = PhasedStore(AUDIT, make(Ledger))
    return OrderedCommits({DEFAULT_STORE: DynamoDBUnitOfWorkFactory(), AUDIT: Factory(peer)}), peer


@pytest.fixture
async def interrupted_write(
    request: pytest.FixtureRequest,
    gated_write: tuple[WriteCancellationExecutor, DynamoDBRepository[Product, int]],
    coordinator: OrderedCommits,
) -> tuple[InvocationScope, asyncio.CancelledError]:
    executor, repository = gated_write
    prefix, write = request.param
    executor.acknowledged_prefix = prefix
    async with (
        InvocationScope.open(coordinator) as scope,
        scope.frame(make(Frame, primary=DEFAULT_STORE)),
    ):
        with pytest.raises(asyncio.CancelledError) as cancelled:
            await write(repository)
    return scope, cancelled.value
