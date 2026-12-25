"""Doubles shared by the DynamoDB repository unit tests."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from concurrent.futures import Future, ThreadPoolExecutor
from threading import Event
from typing import Annotated, Any, Protocol
from uuid import UUID

from loom.core.di.container import LoomContainer
from loom.core.model import BaseModel, ColumnField, Field, Float, Integer, LoomStruct, String
from loom.core.stores import StoreWiring
from loom.core.stores.catalog import StoreKey
from loom.stores.dynamodb.repository import DynamoDBRepository
from loom.stores.dynamodb.table import DynamoDBTable

AUDIT = StoreKey("audit")


class AcmeProductView(LoomStruct):
    id: int


class AcmeProductViewRepository(DynamoDBRepository[AcmeProductView, Any]):
    pass


class Product(BaseModel):
    __tablename__ = "products"
    id: Annotated[int, Integer, Field(primary_key=True)]
    name: Annotated[str, String] = ""
    price: Annotated[float, Float] = 0.0


class ProductCreate(BaseModel):
    id: Annotated[int, Integer, Field(primary_key=True)]
    name: Annotated[str, String] = ""
    price: Annotated[float, Float] = 0.0


class ProductUpdate(BaseModel):
    name: Annotated[str, String] = ""


class RegistryContainer(Protocol):
    def __call__(
        self, logical_models: tuple[type[LoomStruct], ...] = (), *, store: StoreKey = ...
    ) -> LoomContainer: ...


class Badge(BaseModel):
    __tablename__ = "badges"
    id: UUID = ColumnField(primary_key=True)
    label: str = ""


class RequestRow(BaseModel):
    __tablename__ = "request"
    __table__ = DynamoDBTable(
        partition_key="run_id", sort_key="key", time_to_live_attribute="delete_after"
    )
    run_id: str = ColumnField(primary_key=True)
    key: str = ColumnField(primary_key=True)
    delete_after: int | None = None


class ModelFactory(Protocol):
    def __call__(
        self,
        keys: dict[str, object],
        table: DynamoDBTable,
        *,
        default: Callable[[], object] = ...,
        **columns: object,
    ) -> type[BaseModel]: ...


class WiringFactory(Protocol):
    def __call__(
        self, models: tuple[type[BaseModel], ...] = ..., *, table: str = ...
    ) -> StoreWiring: ...


class WriteCancellationExecutor(ThreadPoolExecutor):
    """Cancel the caller when a selected request starts on the worker."""

    def __init__(self) -> None:
        super().__init__(max_workers=1)
        self.requests: list[Future[Any]] = []
        self._release = Event()
        self.acknowledged_prefix = 0

    def submit(self, fn: Callable[..., Any], /, *args: Any, **kwargs: Any) -> Future[Any]:
        if len(self.requests) == self.acknowledged_prefix:
            owner = asyncio.current_task()
            assert owner is not None

            def accepted() -> Any:
                owner.get_loop().call_soon_threadsafe(owner.cancel, "accepted write")
                if not self._release.wait(timeout=10):
                    raise TimeoutError("test did not release the DynamoDB write")
                return fn(*args, **kwargs)

            request = super().submit(accepted)
        else:
            request = super().submit(fn, *args, **kwargs)
        self.requests.append(request)
        return request

    def release(self) -> None:
        """Let the accepted call reach DynamoDB."""
        self._release.set()
