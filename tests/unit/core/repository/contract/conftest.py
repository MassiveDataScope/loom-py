"""Backend contract suite fixtures (FR-014).

Every backend runs the same tests over the same neutral ``AcmeContractOrder`` model; a
test that needs a capability the backend does not declare skips with the
capability name. Expected query results come from :func:`oracle`, a pure
Python evaluation of the seed data, so one ``QuerySpec`` must yield the same
rows on every backend. Mongo runs twice: ``mongo`` autocommits through
:class:`NoOpMongoUnitOfWork`, and ``mongo-transactional`` joins
:class:`MongoUnitOfWork`.
"""

from __future__ import annotations

import re
import weakref
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from typing import Any, cast
from uuid import UUID

import pytest

from loom.core.model import (
    BaseModel,
    ModelDeclaration,
)
from loom.core.stores.catalog import DEFAULT_STORE
from loom.core.stores.repository import CursorCodec, FilterGroup, FilterOp, FilterSpec, SortSpec
from loom.stores.dynamodb.repository import DynamoDBRepository
from loom.stores.dynamodb.uow import DynamoDBUnitOfWork
from loom.stores.mongo.repository import MongoRepository
from loom.stores.mongo.uow import MongoSessions, MongoUnitOfWork, NoOpMongoUnitOfWork
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository
from loom.stores.sqlalchemy.schema import compile_all, get_compiled
from loom.stores.sqlalchemy.uow import SQLAlchemyUnitOfWork
from loom.testing import make
from loom.testing.in_memory import InMemoryRepository
from tests.helpers.aws import moto_client
from tests.helpers.dynamodb import MotoTable
from tests.helpers.persistence import open_session_manager_at

from ..mongo._fake import FakeMongoClient
from ._doubles import SEED, STANDARD_CAPABILITIES, AcmeContractOrder, BackendCase
from ._fixtures import (
    open_repository as open_repository,
)
from ._fixtures import (
    repository as repository,
)
from ._fixtures import (
    seeded as seeded,
)
from ._fixtures import (
    stored_row as stored_row,
)


def seed_rows() -> list[dict[str, Any]]:
    """Return the seed as plain field dicts, the input of :func:`oracle`."""
    return [
        {
            "id": row.id,
            "customer": row.customer,
            "amount": row.amount,
            "status": row.status,
            "created_at": row.created_at,
            "note": row.note,
        }
        for row in SEED
    ]


def _like_matches(value: str, pattern: str, flags: re.RegexFlag) -> bool:
    regex = "".join(
        ".*" if char == "%" else "." if char == "_" else re.escape(char) for char in pattern
    )
    return re.fullmatch(regex, value, flags) is not None


_PREDICATES: dict[FilterOp, Callable[[Any, Any], bool]] = {
    FilterOp.EQ: lambda value, expected: value == expected,
    FilterOp.NE: lambda value, expected: value != expected,
    FilterOp.GT: lambda value, expected: value > expected,
    FilterOp.GTE: lambda value, expected: value >= expected,
    FilterOp.LT: lambda value, expected: value < expected,
    FilterOp.LTE: lambda value, expected: value <= expected,
    FilterOp.IN: lambda value, expected: value in expected,
    FilterOp.LIKE: lambda value, expected: _like_matches(value, expected, re.NOFLAG),
    FilterOp.ILIKE: lambda value, expected: _like_matches(value, expected, re.IGNORECASE),
}


def _holds(row: dict[str, Any], spec: FilterSpec) -> bool:
    """SQL three-valued logic: a comparison against NULL is never true."""
    value = row[spec.field]
    if spec.op is FilterOp.IS_NULL:
        return value is None
    return value is not None and _PREDICATES[spec.op](value, spec.value)


def _matches(row: dict[str, Any], group: FilterGroup) -> bool:
    verdicts = [_holds(row, spec) for spec in group.filters]
    return any(verdicts) if group.op == "OR" else all(verdicts)


def oracle(
    rows: list[dict[str, Any]],
    filters: FilterGroup | None = None,
    sort: tuple[SortSpec, ...] = (),
) -> list[int]:
    """Return the ids *filters* select from *rows*, ordered by *sort* then id."""
    selected = [row for row in rows if filters is None or _matches(row, filters)]
    selected.sort(key=lambda row: row["id"])
    for spec in reversed(sort):
        selected.sort(key=lambda row: row[spec.field], reverse=spec.direction == "DESC")
    return [row["id"] for row in selected]


@asynccontextmanager
async def _sqlalchemy_repository(
    model: type[BaseModel] = AcmeContractOrder,
) -> AsyncIterator[SQLAlchemyRepository[Any, Any]]:
    compile_all(model)
    manager = open_session_manager_at()
    compiled = get_compiled(model)
    assert compiled is not None
    try:
        async with manager.engine.begin() as connection:
            await connection.run_sync(compiled.metadata.create_all)
        yield SQLAlchemyRepository(
            session_manager=manager,
            model=model,
            cursor_codec=CursorCodec(signing="ephemeral"),
        )
    finally:
        await manager.close()


@asynccontextmanager
async def _dynamodb_repository(
    model: type[BaseModel] = AcmeContractOrder,
) -> AsyncIterator[DynamoDBRepository[Any, Any]]:
    declaration = make(ModelDeclaration, model=model)
    key = declaration.id_attribute
    key_type = "S" if declaration.column_fields[key].python_type in (str, UUID) else "N"
    table_name = declaration.table_name
    client = moto_client("dynamodb")
    MotoTable.create(client, table_name, key_type=key_type, key=key)
    yield DynamoDBRepository(client=client, table_name=table_name, model=model)


@asynccontextmanager
async def _mongo_repository(
    model: type[BaseModel] = AcmeContractOrder,
) -> AsyncIterator[MongoRepository[Any, Any]]:
    collection = FakeMongoClient().collection(make(ModelDeclaration, model=model).table_name)
    yield MongoRepository(model, collection, cursor_codec=CursorCodec(signing="ephemeral"))


# Repository -> client for the transactional mongo case. A weak key keeps the
# mapping off the repository instance (nothing is set on src objects).
_MONGO_CLIENTS: weakref.WeakKeyDictionary[Any, FakeMongoClient] = weakref.WeakKeyDictionary()


def mongo_client_of(repository: Any) -> FakeMongoClient:
    """Return the client the mongo-transactional repository was opened on."""
    return _MONGO_CLIENTS[repository]


@asynccontextmanager
async def _mongo_transactional_repository(
    model: type[BaseModel] = AcmeContractOrder,
) -> AsyncIterator[MongoRepository[Any, Any]]:
    client = FakeMongoClient()
    collection = client.collection(make(ModelDeclaration, model=model).table_name)
    repository = MongoRepository(
        model,
        collection,
        session_provider=MongoSessions(cast(Any, client), store=DEFAULT_STORE),
        cursor_codec=CursorCodec(signing="ephemeral"),
    )
    _MONGO_CLIENTS[repository] = client
    yield repository


async def _fail_sqlalchemy_commit(repository: Any) -> None:
    """Leave a duplicate primary key pending so ``commit`` flushes it and fails."""
    session = repository.session_manager.active_session
    assert session is not None
    session.add(repository.create_object(SEED[1]))


async def _fail_mongo_commit(repository: Any) -> None:
    """Make the next ``commit_transaction`` raise. The fake does not restore state."""
    mongo_client_of(repository).commit_error = ConnectionError("commit lost")


@asynccontextmanager
async def _in_memory_repository(
    model: type[BaseModel] = AcmeContractOrder,
) -> AsyncIterator[InMemoryRepository[Any]]:
    yield InMemoryRepository(model)


CASES: tuple[BackendCase, ...] = (
    make(
        BackendCase,
        name="in-memory",
        repository_factory=_in_memory_repository,
        model=AcmeContractOrder,
        capabilities=STANDARD_CAPABILITIES[InMemoryRepository],
        transactions=False,
        enforces_unique=True,
        composite_keys=True,
        generates_integer_keys=True,
        rejects_write_on_readback_failure=True,
    ),
    make(
        BackendCase,
        name="sqlalchemy",
        keeps_datetime_offsets=False,
        repository_factory=_sqlalchemy_repository,
        model=AcmeContractOrder,
        capabilities=STANDARD_CAPABILITIES[SQLAlchemyRepository],
        transactions=True,
        unit_of_work=lambda repository: SQLAlchemyUnitOfWork(repository.session_manager),
        fail_commit=_fail_sqlalchemy_commit,
        enforces_unique=True,
        composite_keys=True,
        generates_integer_keys=True,
        rejects_write_on_readback_failure=True,
    ),
    make(
        BackendCase,
        name="dynamodb",
        repository_factory=_dynamodb_repository,
        model=AcmeContractOrder,
        capabilities=STANDARD_CAPABILITIES[DynamoDBRepository],
        transactions=False,
        unit_of_work=lambda _repository: DynamoDBUnitOfWork(),
        fixtures=("mocked_aws",),
        refuses_unhashed_business_key=True,
    ),
    make(
        BackendCase,
        name="mongo",
        supports_object_id=True,
        repository_factory=_mongo_repository,
        model=AcmeContractOrder,
        capabilities=STANDARD_CAPABILITIES[MongoRepository],
        transactions=False,
        unit_of_work=lambda _repository: NoOpMongoUnitOfWork(),
    ),
    make(
        BackendCase,
        name="mongo-transactional",
        supports_object_id=True,
        joins_caller_transaction=True,
        rejects_write_on_readback_failure=True,
        repository_factory=_mongo_transactional_repository,
        model=AcmeContractOrder,
        capabilities=STANDARD_CAPABILITIES[MongoRepository],
        transactions=True,
        unit_of_work=lambda repository: MongoUnitOfWork(
            cast(Any, mongo_client_of(repository)), store=DEFAULT_STORE
        ),
        fail_commit=_fail_mongo_commit,
    ),
)


@pytest.fixture(params=CASES, ids=[case.name for case in CASES])
def case(request: pytest.FixtureRequest) -> BackendCase:
    return request.param
