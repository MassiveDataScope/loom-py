"""Models, repository ports, and doubles for binding tests."""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping, Sequence
from typing import Protocol, TypeVar

from loom.core.di.container import LoomContainer
from loom.core.model import BaseModel, ColumnField, LoomStruct
from loom.core.stores.catalog import DEFAULT_STORE, StoreKey
from loom.core.stores.repository import BulkCreatable, Creatable, Readable
from loom.core.stores.repository.registry import RepositoryBuildContext
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository


class RepositoryContainerFactory(Protocol):
    def __call__(
        self,
        served_models: Mapping[StoreKey, Sequence[type[BaseModel]]],
        *,
        explicit_models: Sequence[type[LoomStruct]] = (),
        repository_type: type = object,
        container: LoomContainer | None = None,
    ) -> LoomContainer: ...


class Order(BaseModel):
    __tablename__ = "registration_orders"

    id: int = ColumnField(primary_key=True)


ORDER_MODELS = {DEFAULT_STORE: (Order,)}


class UrgentOrder(Order):
    __tablename__ = "registration_urgent_orders"


class Invoice(Order):
    __tablename__ = "registration_invoices"


class Refund(Order):
    __tablename__ = "registration_refunds"


class Customer(Order):
    __tablename__ = "registration_customers"


class Shipment(Order):
    __tablename__ = "registration_shipments"


class Product(Order):
    __tablename__ = "registration_products"


class Return(Order):
    __tablename__ = "registration_returns"


class OrderView(LoomStruct):
    id: int


class OrderViewRepository(SQLAlchemyRepository[OrderView, int]):
    pass


ModelT = TypeVar("ModelT", covariant=True)


class OrderLookup(Protocol[ModelT]):
    def lookup(self) -> ModelT | None: ...


class OrderAudit(Protocol):
    def audit(self) -> None: ...


class DefaultOrderRepository(Readable[Order], OrderLookup[Order]):
    pass


class BulkOrderRepository(Creatable[Order], BulkCreatable[Order]):
    pass


class RegisteredOrderRepository(
    Readable[Order], OrderLookup[Order], OrderAudit, BulkOrderRepository
):
    pass


class WrappedRepository:
    """Expose the original repository so tests can inspect the decoration."""

    def __init__(self, repository: object) -> None:
        self.repository = repository


class CountingDecorator:
    """Record how many times the repository decorator runs."""

    def __init__(self) -> None:
        self.calls = 0

    def __call__(self, repository: object) -> WrappedRepository:
        self.calls += 1
        return WrappedRepository(repository)


class CountingBuilder:
    """A store repository builder that records every repository it builds."""

    def __init__(self) -> None:
        self.builds: Counter[type] = Counter()
        self.instances: list[object] = []

    def __call__(self, context: RepositoryBuildContext, /) -> object:
        self.builds[context.model] += 1
        instance = context.repository_type()
        self.instances.append(instance)
        return instance
