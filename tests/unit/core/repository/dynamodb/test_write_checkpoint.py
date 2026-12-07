"""DynamoDB writes go through the invocation scope's checkpoint (ADR 0008, T096)."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from typing import Annotated, Any, NoReturn

import pytest
from botocore.exceptions import ClientError

from loom.core.errors import (
    Conflict,
    ScopeOwnershipError,
    StoresNotCommittedError,
    UndeclaredStoreWrite,
)
from loom.core.model import BaseModel, Field, Integer, String
from loom.core.stores.catalog import DEFAULT_STORE, StoreKey
from loom.core.stores.repository import OnConflict
from loom.core.stores.uow.coordinator import NonTransactional, OrderedCommits
from loom.core.stores.uow.scope import Frame, invocation, invocation_error
from loom.stores.dynamodb.repository import DynamoDBRepository
from loom.stores.dynamodb.uow import DynamoDBUnitOfWorkFactory
from tests.helpers.dynamodb import MotoTable
from tests.unit.core.uow._coordinator_fakes import Factory, Ledger, PhasedStore

from .doubles import Product, ProductCreate, ProductUpdate

AUDIT = StoreKey("audit")

Write = Callable[[DynamoDBRepository[Any, int]], Awaitable[object]]


class AuditEntry(BaseModel):
    __tablename__ = "audit_entries"
    __store__ = "audit"
    id: Annotated[int, Integer, Field(primary_key=True)]
    name: Annotated[str, String] = ""
    price: float = 0.0


WRITES = [
    pytest.param(lambda repo: repo.create(ProductCreate(id=2)), id="create"),
    pytest.param(lambda repo: repo.update(1, ProductUpdate(name="n")), id="update"),
    pytest.param(lambda repo: repo.delete(1), id="delete"),
    pytest.param(lambda repo: repo.create_many([ProductCreate(id=2)]), id="create_many"),
    pytest.param(
        lambda repo: repo.create_many([ProductCreate(id=2)], on_conflict=OnConflict.IGNORE),
        id="create_many-ignore",
    ),
]


@pytest.fixture
def coordinator() -> OrderedCommits:
    return OrderedCommits(
        {DEFAULT_STORE: DynamoDBUnitOfWorkFactory(), AUDIT: DynamoDBUnitOfWorkFactory()}
    )


class TestDynamoDBUndeclaredStoreWrite:
    @pytest.mark.parametrize("write", WRITES)
    async def test_a_write_to_an_undeclared_store_calls_no_client_method(
        self,
        coordinator: OrderedCommits,
        refusing_client: Any,
        write: Write,
    ) -> None:
        audit: DynamoDBRepository[Any, int] = DynamoDBRepository(
            refusing_client, "products", AuditEntry
        )

        async with invocation(coordinator) as scope, scope.frame(Frame(DEFAULT_STORE)):
            with pytest.raises(UndeclaredStoreWrite, match="store 'audit'"):
                await write(audit)

    async def test_empty_patch_reads_an_undeclared_store(
        self, coordinator: OrderedCommits, products_table: MotoTable
    ) -> None:
        audit = DynamoDBRepository(products_table.client, "products", AuditEntry)

        async with invocation(coordinator) as scope, scope.frame(Frame(DEFAULT_STORE)):
            assert await audit.update(19, {}) is None


class TestDynamoDBDeclaredWrite:
    async def test_a_declared_write_is_reported_as_written(
        self, coordinator: OrderedCommits, products_table: MotoTable
    ) -> None:
        products: DynamoDBRepository[Any, int] = DynamoDBRepository(
            products_table.client, "products", Product
        )

        async with invocation(coordinator) as scope:
            async with scope.frame(Frame(DEFAULT_STORE)):
                await products.create(ProductCreate(id=1))
            outcome = await coordinator.finish(scope, None)

        assert outcome.stores == (NonTransactional(DEFAULT_STORE, wrote=True),)

    @pytest.mark.parametrize(
        "write",
        [
            pytest.param(lambda repo: repo.update(9, ProductUpdate(name="n")), id="update"),
            pytest.param(lambda repo: repo.delete(9), id="delete"),
        ],
    )
    async def test_a_write_to_a_missing_item_is_not_reported_as_written(
        self, coordinator: OrderedCommits, write: Write, products_table: MotoTable
    ) -> None:
        products: DynamoDBRepository[Any, int] = DynamoDBRepository(
            products_table.client, "products", Product
        )

        async with invocation(coordinator) as scope:
            async with scope.frame(Frame(DEFAULT_STORE)):
                await write(products)
            outcome = await coordinator.finish(scope, None)

        assert outcome.stores == (NonTransactional(DEFAULT_STORE, wrote=False),)

    async def test_a_write_from_a_gather_child_is_refused(
        self, coordinator: OrderedCommits, products_table: MotoTable
    ) -> None:
        products: DynamoDBRepository[Any, int] = DynamoDBRepository(
            products_table.client, "products", Product
        )

        async with invocation(coordinator) as scope, scope.frame(Frame(DEFAULT_STORE)):
            child = asyncio.ensure_future(products.create(ProductCreate(id=1)))
            with pytest.raises(ScopeOwnershipError):
                await child

        assert products_table.items_by_id() == {}


def _unavailable(**kwargs: Any) -> NoReturn:
    raise ClientError({"Error": {"Code": "ServiceUnavailable", "Message": "x"}}, "PutItem")


class TestDynamoDBFailedWriteCheckpoint:
    @pytest.mark.parametrize(
        ("unavailable", "raised", "wrote"),
        [
            pytest.param(False, Conflict, False, id="condition-failed"),
            pytest.param(True, StoresNotCommittedError, True, id="may-have-written"),
        ],
    )
    async def test_a_failed_write_beside_a_transactional_store_counts_only_if_it_may_have_landed(
        self,
        monkeypatch: pytest.MonkeyPatch,
        unavailable: bool,
        raised: type[Exception],
        wrote: bool,
        products_table: MotoTable,
    ) -> None:
        audit = PhasedStore(AUDIT, Ledger())
        coordinator = OrderedCommits(
            {DEFAULT_STORE: DynamoDBUnitOfWorkFactory(), AUDIT: Factory(audit)}
        )
        products: DynamoDBRepository[Any, int] = DynamoDBRepository(
            products_table.client, "products", Product
        )
        await products.create(ProductCreate(id=1))
        if unavailable:
            monkeypatch.setattr(products_table.client, "put_item", _unavailable)
        again = ProductCreate(id=1)

        async with invocation(coordinator) as scope:
            async with scope.frame(Frame(DEFAULT_STORE, frozenset({AUDIT}))):
                scope.participant_for(AUDIT, audit.owner, write=True)
                with pytest.raises((Conflict, ClientError)) as failed:
                    await products.create(again)
            outcome = await coordinator.finish(scope, failed.value)

        assert isinstance(invocation_error(outcome, failed.value), raised)
        assert NonTransactional(DEFAULT_STORE, wrote=wrote) in outcome.stores

    async def test_a_cancelled_bulk_transaction_beside_a_transactional_store_is_a_conflict(
        self, products_table: MotoTable
    ) -> None:
        audit = PhasedStore(AUDIT, Ledger())
        coordinator = OrderedCommits(
            {DEFAULT_STORE: DynamoDBUnitOfWorkFactory(), AUDIT: Factory(audit)}
        )
        products: DynamoDBRepository[Any, int] = DynamoDBRepository(
            products_table.client, "products", Product
        )
        await products.create(ProductCreate(id=1))

        async with invocation(coordinator) as scope:
            async with scope.frame(Frame(DEFAULT_STORE, frozenset({AUDIT}))):
                scope.participant_for(AUDIT, audit.owner, write=True)
                with pytest.raises(Conflict) as failed:
                    await products.create_many([ProductCreate(id=2), ProductCreate(id=1)])
            outcome = await coordinator.finish(scope, failed.value)

        assert isinstance(invocation_error(outcome, failed.value), Conflict)
        assert NonTransactional(DEFAULT_STORE, wrote=False) in outcome.stores
