"""Doubles shared by the DynamoDB repository unit tests."""

from __future__ import annotations

from threading import Barrier, Lock
from typing import Annotated, Any, Protocol
from uuid import UUID

from loom.core.di.container import LoomContainer
from loom.core.model import BaseModel, ColumnField, Field, Float, Integer, LoomStruct, String
from loom.stores.dynamodb.repository import DynamoDBRepository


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
    def __call__(self, logical_models: tuple[type[LoomStruct], ...] = ()) -> LoomContainer: ...


class Badge(BaseModel):
    __tablename__ = "badges"
    id: UUID = ColumnField(primary_key=True)
    label: str = ""


class OverlappingPuts:
    """Track one client's bounded SDK calls on the worker threads."""

    def __init__(self) -> None:
        self.barrier = Barrier(2, timeout=5)
        self.lock = Lock()
        self.started: set[int] = set()
        self.finished: set[int] = set()
        self.peak = 0

    def put_item(self, *, Item: dict[str, Any], **options: Any) -> None:
        key = int(Item["id"]["N"])
        with self.lock:
            self.started.add(key)
            self.peak = max(self.peak, len(self.started - self.finished))
        self.barrier.wait()
        with self.lock:
            self.finished.add(key)
