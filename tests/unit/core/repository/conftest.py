"""Fixtures of the repository catalog tests: two stores, one table name served by both."""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping, Sequence
from typing import Protocol

import msgspec
import pytest

from loom.core.di.container import LoomContainer
from loom.core.model import BaseModel, ColumnField, LoomStruct
from loom.core.stores.catalog import DEFAULT_STORE, StoreKey
from loom.core.stores.repository import (
    BulkCreatable,
    Creatable,
    OnConflict,
    Readable,
    RepositoryCatalog,
)
from loom.core.stores.repository.registration import RepositoryRegistrationModule
from loom.core.stores.repository.registry import DefaultRepositoryBuilder, RepositoryBuildContext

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


class CountingBuilder:
    """A default repository builder that records every repository it builds."""

    def __init__(self, repository_type: type = object) -> None:
        self.repository_type = repository_type
        self.builds: Counter[type] = Counter()

    def __call__(self, context: RepositoryBuildContext) -> object:
        self.builds[context.model] += 1
        return self.repository_type()


@pytest.fixture
def served_models() -> dict[StoreKey, tuple[type[BaseModel], ...]]:
    return {
        DEFAULT_STORE: (AcmeInvoice, AcmeSharedDefault),
        LEDGER: (AcmeOrder, AcmeSharedLedger),
    }


@pytest.fixture
def builder() -> CountingBuilder:
    return CountingBuilder()


class RepositoryContainerFactory(Protocol):
    def __call__(
        self,
        served_models: Mapping[StoreKey, Sequence[type[BaseModel]]],
        *,
        explicit_models: Sequence[type[LoomStruct]] = (),
        default_repository_type: type | None = None,
        default_builder: DefaultRepositoryBuilder | None = None,
        container: LoomContainer | None = None,
    ) -> LoomContainer: ...


@pytest.fixture
def repository_container(builder: CountingBuilder) -> RepositoryContainerFactory:
    def build(
        served_models: Mapping[StoreKey, Sequence[type[BaseModel]]],
        *,
        explicit_models: Sequence[type[LoomStruct]] = (),
        default_repository_type: type | None = None,
        default_builder: DefaultRepositoryBuilder | None = None,
        container: LoomContainer | None = None,
    ) -> LoomContainer:
        if container is None:
            container = LoomContainer()
        for store, models in served_models.items():
            RepositoryRegistrationModule.for_store(
                models=models,
                explicit_models=explicit_models,
                build_registered_repository=lambda _, registration: registration.repository_type(),
                default_repository_type=default_repository_type,
                default_builder=builder if default_builder is None else default_builder,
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


class Order(BaseModel):
    __tablename__ = "registration_orders"

    id: int = ColumnField(primary_key=True)
    name: str = ColumnField(length=50)


class UrgentOrder(Order):
    __tablename__ = "registration_urgent_orders"


class OrderLookup(Protocol):
    def lookup(self) -> Order | None: ...


class DefaultOrderRepository(Readable[Order], OrderLookup):
    pass


class BulkOrderRepository(Creatable[Order], BulkCreatable[Order]):
    async def create(self, data: msgspec.Struct) -> Order:  # pragma: no cover - never invoked
        raise AssertionError("not exercised")

    async def create_many(
        self, data: Sequence[msgspec.Struct], *, on_conflict: OnConflict = OnConflict.ERROR
    ) -> tuple[Order, ...]:  # pragma: no cover - never invoked
        raise AssertionError("not exercised")


@pytest.fixture
def default_order_bindings(repository_container: RepositoryContainerFactory) -> LoomContainer:
    return repository_container(
        {DEFAULT_STORE: (Order,)},
        explicit_models=(UrgentOrder,),
        default_repository_type=DefaultOrderRepository,
    )


@pytest.fixture
def bulk_order_bindings(repository_container: RepositoryContainerFactory) -> LoomContainer:
    return repository_container(
        {DEFAULT_STORE: (Order,)},
        default_repository_type=BulkOrderRepository,
        default_builder=CountingBuilder(BulkOrderRepository),
    )
