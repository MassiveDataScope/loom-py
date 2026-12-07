"""Contract suite (FR-014) against a real MongoDB replica set (US2, SC-002).

The unit lane runs the contract over an in-memory fake; this lane runs the
very same test functions against the ``mongo`` service of
``docker-compose.local.yaml``. Each ``test_*.py`` module here re-exports one
contract module with ``from ... import *`` so a contract test added later
runs here without a copy, and this conftest overrides the ``case`` fixture
with a real-server :class:`BackendCase` (``transactions`` on, so the
rollback test runs for real). ``repository`` and ``seeded`` are the contract
fixtures themselves, re-exported so they resolve against that ``case``.

Gating: the server is probed once per session with a short server-selection
timeout; unreachable means every test skips at once, naming the command that
starts it. Every test gets its own collection inside one database named per
session, dropped at session end.
"""

from __future__ import annotations

import os
from collections.abc import AsyncIterator, Callable, Iterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any
from uuid import uuid4

import pytest
from pymongo import AsyncMongoClient, MongoClient
from pymongo.asynchronous.collection import AsyncCollection
from pymongo.errors import PyMongoError

from loom.core.model import BaseModel, ModelDeclaration
from loom.core.stores.catalog import DEFAULT_STORE
from loom.core.stores.repository import CursorCodec
from loom.stores.mongo.repository import MongoRepository
from loom.stores.mongo.uow import MongoSessions, MongoUnitOfWork
from loom.testing import make
from tests.unit.core.repository.contract._doubles import (
    STANDARD_CAPABILITIES,
    AcmeContractOrder,
    BackendCase,
)
from tests.unit.core.repository.contract._fixtures import (
    open_repository as open_repository,
)
from tests.unit.core.repository.contract._fixtures import (
    repository as repository,
)
from tests.unit.core.repository.contract._fixtures import (
    seeded as seeded,
)
from tests.unit.core.repository.contract._fixtures import (
    stored_row as stored_row,
)
from tests.unit.core.repository.mongo.doubles import Article

from ._doubles import AUDIT, Event, _Audit, _Commands

URI_ENV_VAR = "LOOM_MONGO_IT_URI"
DEFAULT_URI = "mongodb://localhost:27017/?replicaSet=rs0"
_SERVER_SELECTION_TIMEOUT_MS = 2_000


@dataclass(frozen=True)
class _SessionDatabase:
    """The database of this test session; ``skip_reason`` is set when unreachable."""

    uri: str
    name: str
    skip_reason: str | None


@pytest.fixture(scope="session")
def mongo_database() -> Iterator[_SessionDatabase]:
    uri = os.environ.get(URI_ENV_VAR, DEFAULT_URI)
    name = f"loom_it_{uuid4().hex}"
    with MongoClient(uri, serverSelectionTimeoutMS=_SERVER_SELECTION_TIMEOUT_MS) as client:
        database = _SessionDatabase(uri, name, _probe(client, uri))
        yield database
        if database.skip_reason is None:
            client.drop_database(name)


def redact_uri(uri: str) -> str:
    """Return ``uri`` with its password masked, for messages that may be logged."""
    from loom.core.model.redaction import mask_dsn

    return mask_dsn(uri)


def _probe(client: MongoClient[Any], uri: str) -> str | None:
    try:
        client.admin.command("ping")
    except PyMongoError as exc:
        return (
            f"MongoDB not reachable at {redact_uri(uri)} ({type(exc).__name__}) — start it "
            "with 'docker compose -f docker-compose.local.yaml up -d mongo' or point "
            f"{URI_ENV_VAR} at a replica set"
        )
    return None


@pytest.fixture
async def mongo_client(mongo_database: _SessionDatabase) -> AsyncIterator[AsyncMongoClient[Any]]:
    """A client per test: pymongo binds its sockets to the running event loop."""
    if mongo_database.skip_reason is not None:
        pytest.skip(mongo_database.skip_reason)
    client: AsyncMongoClient[Any] = AsyncMongoClient(
        mongo_database.uri, tz_aware=True, serverSelectionTimeoutMS=_SERVER_SELECTION_TIMEOUT_MS
    )
    try:
        yield client
    finally:
        await client.close()


@pytest.fixture
def repository_over(
    mongo_client: AsyncMongoClient[Any], ephemeral_cursor_codec: CursorCodec
) -> Callable[[AsyncCollection[Any], type[BaseModel]], MongoRepository[Any, Any]]:
    """Build repositories over collections using this test's client and codec."""

    def build(
        collection: AsyncCollection[Any], model: type[BaseModel]
    ) -> MongoRepository[Any, Any]:
        return MongoRepository(
            model,
            collection,
            session_provider=MongoSessions(mongo_client, store=DEFAULT_STORE),
            cursor_codec=ephemeral_cursor_codec,
        )

    return build


@pytest.fixture
def fresh_collection(
    mongo_client: AsyncMongoClient[Any], mongo_database: _SessionDatabase
) -> Callable[[type[BaseModel]], AsyncCollection[Any]]:
    """Build an empty collection of the session database for a model, named per call."""

    def build(model: type[BaseModel]) -> AsyncCollection[Any]:
        return mongo_client[mongo_database.name][
            f"{make(ModelDeclaration, model=model).table_name}_{uuid4().hex}"
        ]

    return build


@pytest.fixture
async def articles(
    fresh_collection: Callable[[type[BaseModel]], AsyncCollection[Any]],
    repository_over: Callable[[AsyncCollection[Any], type[BaseModel]], MongoRepository[Any, Any]],
) -> MongoRepository[Any, Any]:
    """An ``Article`` repository whose collection has a unique index on ``title``."""
    collection = fresh_collection(Article)
    await collection.create_index("title", unique=True)
    return repository_over(collection, Article)


@pytest.fixture
def case(
    mongo_client: AsyncMongoClient[Any],
    fresh_collection: Callable[[type[BaseModel]], AsyncCollection[Any]],
    repository_over: Callable[[AsyncCollection[Any], type[BaseModel]], MongoRepository[Any, Any]],
) -> BackendCase:
    @asynccontextmanager
    async def open_repository(
        model: type[BaseModel] = AcmeContractOrder,
    ) -> AsyncIterator[MongoRepository[Any, Any]]:
        yield repository_over(fresh_collection(model), model)

    return BackendCase(
        name="mongo",
        supports_object_id=True,
        joins_caller_transaction=True,
        rejects_write_on_readback_failure=True,
        repository_factory=open_repository,
        model=AcmeContractOrder,
        capabilities=STANDARD_CAPABILITIES[MongoRepository],
        transactions=True,
        unit_of_work=lambda _repository: MongoUnitOfWork(mongo_client, store=DEFAULT_STORE),
    )


@pytest.fixture
async def events(
    mongo_client: AsyncMongoClient[Any],
    mongo_database: _SessionDatabase,
    ephemeral_cursor_codec: CursorCodec,
) -> MongoRepository[Event, str]:
    return MongoRepository(
        Event,
        mongo_client[mongo_database.name]["events"],
        cursor_codec=ephemeral_cursor_codec,
    )


@pytest.fixture
async def audit(mongo_database: Any, ephemeral_cursor_codec: CursorCodec) -> AsyncIterator[_Audit]:
    if mongo_database.skip_reason is not None:
        pytest.skip(mongo_database.skip_reason)
    commands = _Commands()
    client: AsyncMongoClient[Any] = AsyncMongoClient(
        mongo_database.uri,
        tz_aware=True,
        serverSelectionTimeoutMS=2_000,
        event_listeners=[commands],
    )
    collection = client[mongo_database.name][f"audit_{uuid4().hex}"]
    # A transaction cannot create the collection implicitly on 4.2.
    await collection.database.create_collection(collection.name)
    orders = MongoRepository(
        AcmeContractOrder,
        collection,
        session_provider=MongoSessions(client, AUDIT),
        cursor_codec=ephemeral_cursor_codec,
    )
    commands.names.clear()
    try:
        yield _Audit(client, commands, orders)
    finally:
        await client.close()
