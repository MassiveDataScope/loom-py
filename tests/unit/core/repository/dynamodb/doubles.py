"""Doubles shared by the DynamoDB repository unit tests."""

from __future__ import annotations

import asyncio
from functools import partial
from threading import Event
from typing import Annotated, Any, Protocol
from uuid import UUID

from botocore.exceptions import ClientError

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


class GatedDynamoWrite:
    """Pause one accepted client call until the test releases it."""

    def __init__(self, client: Any) -> None:
        self._client = client
        self._loop = asyncio.get_running_loop()
        self._release = Event()
        self._finished = asyncio.Event()
        self._owner: asyncio.Task[Any] | None = None
        self._prefix = 0
        self._rejection: ClientError | None = None
        self.started: list[str] = []
        self.finished: list[str] = []
        self.acknowledged: list[str] = []

    def cancel_on_acceptance(self, acknowledged: int = 0) -> None:
        """Cancel the calling task when a request follows the acknowledged prefix."""
        self._owner = asyncio.current_task()
        self._prefix = acknowledged

    def __getattr__(self, name: str) -> Any:
        return partial(self._call, name)

    def _call(self, name: str, **kwargs: Any) -> Any:
        self.started.append(name)
        owner = self._owner
        blocked = owner is not None and len(self.started) == self._prefix + 1
        try:
            if blocked:
                assert owner is not None
                self._loop.call_soon_threadsafe(owner.cancel, "accepted write")
                if not self._release.wait(timeout=10):
                    raise TimeoutError("test did not release the DynamoDB write")
                if self._rejection is not None:
                    raise self._rejection
            response = getattr(self._client, name)(**kwargs)
            self.acknowledged.append(name)
            return response
        finally:
            self.finished.append(name)
            if blocked:
                self._loop.call_soon_threadsafe(self._finished.set)

    def release(self) -> None:
        """Let the accepted call reach the backing client."""
        self._release.set()

    def reject(self) -> None:
        """Release the call with a definitive conditional rejection."""
        self._rejection = ClientError(
            {"Error": {"Code": "ConditionalCheckFailedException"}}, self.started[-1]
        )
        self.release()

    async def wait_for_finish(self) -> None:
        """Wait for the accepted call, independent of its cancelled waiter."""
        await asyncio.wait_for(self._finished.wait(), timeout=10)
