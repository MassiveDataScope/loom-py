"""Doubles shared by the DynamoDB repository unit tests."""

from __future__ import annotations

from typing import Annotated, Any, Protocol
from uuid import UUID

from loom.core.di.container import LoomContainer
from loom.core.model import BaseModel, ColumnField, Field, Float, Integer, LoomStruct, String
from loom.core.stores.catalog import StoreKey
from loom.stores.dynamodb.repository import DynamoDBRepository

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
    def __call__(self, logical_models: tuple[type[LoomStruct], ...] = ()) -> LoomContainer: ...


class Badge(BaseModel):
    __tablename__ = "badges"
    id: UUID = ColumnField(primary_key=True)
    label: str = ""
