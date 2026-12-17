from __future__ import annotations

from collections.abc import AsyncIterator, Callable, Iterator
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from enum import Enum

import pytest
from fastapi.testclient import TestClient

from loom.core.identity import Identity
from loom.core.model import BaseModel, ColumnField
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.core.stores.catalog import DEFAULT_STORE
from loom.core.stores.uow.coordinator import OrderedCommits
from loom.core.stores.uow.scope import Frame, InvocationScope
from loom.stores.dynamodb.uow import DynamoDBUnitOfWork
from loom.testing import make
from loom.testing.http_harness import HttpTestHarness
from loom.testing.in_memory import InMemoryRepository
from loom.testing.overrides import Override
from tests.helpers.jobs import JobActivity
from tests.unit.testing._doubles import BuiltHarness, Product, ProductInterface, RestockInterface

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


@pytest.fixture(scope="module")
def override_harness(installed: InstalledEntryPoints) -> Iterator[BuiltHarness]:
    """One harness serving a seeded product, built once for the module."""
    baseline = InMemoryRepository(Product)
    baseline.seed(make(Product, id=1, name="baseline"))
    harness = HttpTestHarness(overrides=[Override.repository(Product, baseline)])
    with harness.build_app(interfaces=[ProductInterface], installed=installed) as client:
        yield BuiltHarness(harness=harness, client=client, composed=harness.application)


@pytest.fixture
def restock_client(activity: JobActivity, installed: InstalledEntryPoints) -> Iterator[TestClient]:
    """A client of the restock route, its jobs recording into *activity*."""
    harness = HttpTestHarness(
        overrides=[
            Override.repository(Product, InMemoryRepository(Product)),
            Override.instance(JobActivity, activity),
        ]
    )
    with harness.build_app(interfaces=[RestockInterface], installed=installed) as client:
        yield client


@pytest.fixture
def reader_identity() -> Identity:
    return make(Identity, subject="user-1", roles=("reader",), mechanism="test")
