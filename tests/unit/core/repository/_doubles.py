"""Models, repository ports, and doubles for binding tests."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Protocol, TypeVar

from loom.core.di.container import LoomContainer
from loom.core.model import BaseModel, ColumnField, LoomStruct
from loom.core.stores.catalog import DEFAULT_STORE, StoreKey
from loom.core.stores.repository import BulkCreatable, Creatable, Readable
from loom.core.stores.repository.registry import DefaultRepositoryBuilder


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


class Order(BaseModel):
    __tablename__ = "registration_orders"

    id: int = ColumnField(primary_key=True)


ORDER_MODELS = {DEFAULT_STORE: (Order,)}


class UrgentOrder(Order):
    __tablename__ = "registration_urgent_orders"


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
