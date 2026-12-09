"""Fixtures for repository catalogs and bindings."""

from __future__ import annotations

from collections.abc import Mapping, Sequence

import pytest

from loom.core.di.container import LoomContainer
from loom.core.model import BaseModel, ColumnField, LoomStruct
from loom.core.stores.catalog import DEFAULT_STORE, StoreKey
from loom.core.stores.repository import RepositoryCatalog
from loom.core.stores.repository.registration import RepositoryRegistrationModule
from tests.unit.core._doubles import RepositoryRegistrationFactory
from tests.unit.core.repository._doubles import (
    ORDER_MODELS,
    BulkOrderRepository,
    CountingBuilder,
    Customer,
    DefaultOrderRepository,
    Invoice,
    Order,
    Product,
    Refund,
    RepositoryContainerFactory,
    Return,
    Shipment,
    UrgentOrder,
)

LEDGER = StoreKey("ledger")


class AcmeInvoice(BaseModel):
    __tablename__ = "catalog_invoices"

    id: int = ColumnField(primary_key=True)


class AcmeSharedDefault(BaseModel):
    __tablename__ = "catalog_shared"

    id: int = ColumnField(primary_key=True)


class AcmeOrder(BaseModel):
    __tablename__ = "catalog_orders"

    id: int = ColumnField(primary_key=True)


class AcmeSharedLedger(BaseModel):
    __tablename__ = "catalog_shared"

    id: int = ColumnField(primary_key=True)


class AcmeOrderCopy(BaseModel):
    __tablename__ = "catalog_orders"

    id: int = ColumnField(primary_key=True)


class AcmeUnserved(BaseModel):
    __tablename__ = "catalog_unserved"

    id: int = ColumnField(primary_key=True)


@pytest.fixture
def served_models() -> dict[StoreKey, tuple[type[BaseModel], ...]]:
    return {
        DEFAULT_STORE: (AcmeInvoice, AcmeSharedDefault),
        LEDGER: (AcmeOrder, AcmeSharedLedger),
    }


@pytest.fixture
def builder() -> CountingBuilder:
    return CountingBuilder()


@pytest.fixture
def repository_container(builder: CountingBuilder) -> RepositoryContainerFactory:
    def build(
        served_models: Mapping[StoreKey, Sequence[type[BaseModel]]],
        *,
        explicit_models: Sequence[type[LoomStruct]] = (),
        repository_type: type = object,
        container: LoomContainer | None = None,
    ) -> LoomContainer:
        if container is None:
            container = LoomContainer()
        for store, models in served_models.items():
            RepositoryRegistrationModule.for_store(
                models=models,
                explicit_models=explicit_models,
                builder=builder,
                repository_type=repository_type,
                store=store,
            )(container)
        return container

    return build


@pytest.fixture
def container(
    served_models: dict[StoreKey, tuple[type[BaseModel], ...]],
    repository_container: RepositoryContainerFactory,
) -> LoomContainer:
    return repository_container(served_models)


@pytest.fixture
def catalog(
    container: LoomContainer, served_models: dict[StoreKey, tuple[type[BaseModel], ...]]
) -> RepositoryCatalog:
    return RepositoryCatalog(container, served_models)


@pytest.fixture
def registered_order(
    registered_repository: RepositoryRegistrationFactory,
) -> None:
    registered_repository(Order, BulkOrderRepository)


@pytest.fixture
def default_order_bindings(repository_container: RepositoryContainerFactory) -> LoomContainer:
    return repository_container(
        ORDER_MODELS,
        explicit_models=(UrgentOrder,),
        repository_type=DefaultOrderRepository,
    )


@pytest.fixture
def bulk_order_bindings(repository_container: RepositoryContainerFactory) -> LoomContainer:
    return repository_container(ORDER_MODELS, repository_type=BulkOrderRepository)


@pytest.fixture
def mixed_order_bindings(
    registered_repository: RepositoryRegistrationFactory,
    repository_container: RepositoryContainerFactory,
) -> LoomContainer:
    explicit_models = (Order, Invoice, Refund)
    for model in (*explicit_models, Customer, Shipment, Product):
        registered_repository(model, BulkOrderRepository)
    return repository_container(
        {DEFAULT_STORE: (Return, Customer, Invoice, Shipment, UrgentOrder, Product, Refund, Order)},
        explicit_models=explicit_models,
    )
