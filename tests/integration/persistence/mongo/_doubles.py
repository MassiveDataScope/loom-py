"""Models and doubles for this test package."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any

from pymongo import AsyncMongoClient
from pymongo.monitoring import (
    CommandFailedEvent,
    CommandListener,
    CommandStartedEvent,
    CommandSucceededEvent,
)

from loom.core.model import BaseModel, ColumnField, ServerDefault
from loom.core.stores.catalog import StoreKey
from loom.stores.mongo.repository import MongoRepository
from tests.unit.core.repository.contract.conftest import (
    AcmeContractOrder,
)


class Event(BaseModel):
    __tablename__ = "events"

    id: str = ColumnField(primary_key=True, server_default=ServerDefault.UUID4)
    at: datetime = ColumnField()
    created_at: datetime | None = ColumnField(
        server_default=ServerDefault.NOW, nullable=True, default=None
    )


AUDIT = StoreKey("audit")


class _Commands(CommandListener):
    """Names of the commands a client started, in order."""

    def __init__(self) -> None:
        self.names: list[str] = []

    def started(self, event: CommandStartedEvent) -> None:
        self.names.append(event.command_name)

    def succeeded(self, event: CommandSucceededEvent) -> None:
        del event

    def failed(self, event: CommandFailedEvent) -> None:
        del event


@dataclass
class _Audit:
    client: AsyncMongoClient[Any]
    commands: _Commands
    orders: MongoRepository[AcmeContractOrder, int]
