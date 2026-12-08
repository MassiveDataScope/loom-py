from __future__ import annotations

from collections.abc import AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from enum import Enum

import pytest

from loom.core.model import BaseModel, ColumnField
from loom.core.stores.catalog import DEFAULT_STORE
from loom.core.stores.uow.coordinator import OrderedCommits
from loom.core.stores.uow.scope import Frame, InvocationScope
from loom.stores.dynamodb.uow import DynamoDBUnitOfWork
from loom.testing.in_memory import InMemoryRepository

CollectMutations = Callable[[], AbstractAsyncContextManager[InvocationScope]]


class TablelessTicket(BaseModel):
    number: int = ColumnField(primary_key=True)


class TicketCode(Enum):
    FIRST = "first"


class CodedTicket(BaseModel):
    code: TicketCode = ColumnField(primary_key=True)


@pytest.fixture
def tickets() -> InMemoryRepository[TablelessTicket]:
    return InMemoryRepository(TablelessTicket)


@pytest.fixture
def coded_tickets() -> InMemoryRepository[CodedTicket]:
    return InMemoryRepository(CodedTicket)


@pytest.fixture
def collect_memory_mutations() -> CollectMutations:
    @asynccontextmanager
    async def collect() -> AsyncIterator[InvocationScope]:
        async with InvocationScope.transaction(
            OrderedCommits.from_unit_of_work(DEFAULT_STORE, DynamoDBUnitOfWork()),
            Frame(DEFAULT_STORE),
        ) as scope:
            scope.mutations = []
            yield scope

    return collect
