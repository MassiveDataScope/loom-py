"""Fixtures for backend compiler tests."""

from collections.abc import AsyncIterator, Callable, Generator
from contextlib import asynccontextmanager
from functools import partial
from types import SimpleNamespace
from typing import Any, cast

import pytest
from sqlalchemy import ForeignKeyConstraint, MetaData, event
from sqlalchemy.exc import InvalidRequestError
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.orm import Mapper, ORMExecuteState
from sqlalchemy.sql import Select

from loom.core.errors import InvalidUse
from loom.core.model import BaseModel
from loom.core.model.introspection import ModelDeclaration
from loom.core.stores.repository import CursorCodec
from loom.stores.dynamodb.repository import DynamoDBRepository
from loom.stores.mongo.repository import MongoRepository
from loom.stores.sqlalchemy.core_model import CoreModel
from loom.stores.sqlalchemy.relations import RelationResolver
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository
from loom.stores.sqlalchemy.schema import (
    _Compilation,
    compile_all,
    compile_model,
    get_compiled_core,
    get_metadata,
    reset_registry,
)
from loom.testing import InMemoryRepository, make
from tests.helpers.aws import moto_client
from tests.helpers.dynamodb import MotoTable
from tests.unit.core.backend import _doubles
from tests.unit.core.repository.mongo._fake import FakeCollection


@pytest.fixture
def _clean_registry() -> Generator[None, None, None]:
    reset_registry()
    yield
    reset_registry()


@pytest.fixture
def parent_for() -> _doubles.ParentFactory:
    return _doubles.ParentFactory()


@pytest.fixture
def compilation_metadata() -> MetaData:
    metadata = MetaData()
    compile_all(_doubles.Child, metadata=metadata)
    return metadata


@pytest.fixture
def mapped_classes(compilation_metadata: MetaData) -> Generator[list[type], None, None]:
    classes: list[type] = []

    def record(mapper: Mapper, mapped: type) -> None:
        if mapper.local_table.metadata is compilation_metadata:
            classes.append(mapped)

    event.listen(Mapper, "after_mapper_constructed", record)
    try:
        yield classes
    finally:
        event.remove(Mapper, "after_mapper_constructed", record)


@pytest.fixture
def interrupt_mapping() -> Generator[None, None, None]:
    metadata = get_metadata()
    interrupted = False

    def interrupt(mapper: Mapper, mapped: type) -> None:
        nonlocal interrupted
        if not interrupted and mapper.local_table.metadata is metadata:
            interrupted = True
            raise KeyboardInterrupt("mapping interrupted")

    event.listen(Mapper, "after_mapper_constructed", interrupt)
    try:
        yield
    finally:
        event.remove(Mapper, "after_mapper_constructed", interrupt)


@pytest.fixture
async def relation_session() -> AsyncIterator[AsyncSession]:
    engine = create_async_engine(
        "sqlite+aiosqlite://", execution_options={"schema_translate_map": {"warehouse": None}}
    )

    @event.listens_for(engine.sync_engine, "connect")
    def enforce_foreign_keys(connection: Any, _: object) -> None:
        connection.execute("PRAGMA foreign_keys = ON")

    try:
        async with AsyncSession(engine) as session:
            yield session
    finally:
        await engine.dispose()


@pytest.fixture
def reenter_compilation(request: pytest.FixtureRequest) -> Generator[None, None, None]:
    metadata = get_metadata()

    action = getattr(request, "param", partial(compile_all, _doubles.OtherChild))
    attempted = False

    def reenter(mapper: Mapper, mapped: type) -> None:
        nonlocal attempted
        if (
            not attempted
            and mapper.local_table.metadata is metadata
            and mapped.__struct_cls__ is _doubles.Child
        ):
            attempted = True
            action()

    event.listen(Mapper, "after_mapper_constructed", reenter)
    try:
        yield
    finally:
        event.remove(Mapper, "after_mapper_constructed", reenter)


@pytest.fixture
def refused_reentry(reenter_compilation: None) -> MetaData:
    with pytest.raises(InvalidUse, match="A compilation is already in progress"):
        compile_all(_doubles.Child)
    return get_metadata()


@pytest.fixture
def refused_mapping_metadata(
    compilation_metadata: MetaData, parent_for: _doubles.ParentFactory
) -> MetaData:
    rejected = parent_for("children.parent_id", back_populates="missing")
    with pytest.raises(InvalidRequestError, match=r"has no property 'missing'"):
        compile_all(_doubles.OtherChild, rejected, metadata=compilation_metadata)
    return compilation_metadata


@pytest.fixture
def relation_selects(relation_session: AsyncSession) -> Generator[list[Select], None, None]:
    selects: list[Select] = []

    def record(execution: ORMExecuteState) -> None:
        if isinstance(execution.statement, Select):
            selects.append(execution.statement)

    event.listen(relation_session.sync_session, "do_orm_execute", record)
    try:
        yield selects
    finally:
        event.remove(relation_session.sync_session, "do_orm_execute", record)


@pytest.fixture
def seeded_relations(
    relation_session: AsyncSession, _clean_registry: None
) -> _doubles.SeededRelations:
    return _doubles.SeededRelations(relation_session)


@pytest.fixture
async def assignment_rows(seeded_relations: _doubles.SeededRelations) -> None:
    await seeded_relations.seed(
        _doubles.Assignment,
        [
            (_doubles.Assignment, {"id": 1, "code": 29}),
            (_doubles.Assignment, {"id": 29, "code": 40}),
            (_doubles.AssignedItem, {"id": 5, "owner_code": 29}),
            (_doubles.AssignedItem, {"id": 8, "owner_code": None}),
            (_doubles.AssignedDetail, {"id": 5, "owner_code": 29}),
            (_doubles.AssignmentLink, {"id": 2, "owner_code": 29, "item_id": 5}),
        ],
        _doubles.AssignmentLink,
    )


@pytest.fixture
async def parent_with_items(seeded_relations: _doubles.SeededRelations) -> None:
    await seeded_relations.seed(
        _doubles.Assignment,
        [
            (_doubles.AssignedItem, {"id": 5, "owner_code": 29}),
            (_doubles.Assignment, {"id": 1, "code": 29}),
        ],
        _doubles.AssignmentLink,
    )


@pytest.fixture
async def request_rows(seeded_relations: _doubles.SeededRelations) -> None:
    await seeded_relations.seed(
        _doubles.Request,
        [
            (_doubles.Customer, {"id": 2}),
            (_doubles.Customer, {"id": 5}),
            (_doubles.Request, {"id": 1, "requester_id": 2, "approver_id": 5}),
        ],
    )


@pytest.fixture
async def write_order_row(seeded_relations: _doubles.SeededRelations) -> None:
    columns = {"id": 1, "order_code": 17, "amount": 10}
    await seeded_relations.seed(_doubles.WriteOrder, [(_doubles.WriteOrder, columns)])


@pytest.fixture
def memory_write_order() -> InMemoryRepository[_doubles.WriteOrder]:
    return InMemoryRepository(_doubles.WriteOrder)


@pytest.fixture
def memory_write_listing() -> InMemoryRepository[_doubles.WriteListing]:
    return InMemoryRepository(_doubles.WriteListing)


@pytest.fixture
def warehouse_metadata() -> MetaData:
    return MetaData(schema="warehouse")


@pytest.fixture
async def scoped_receipts(
    seeded_relations: _doubles.SeededRelations, warehouse_metadata: MetaData
) -> None:
    await seeded_relations.seed(
        _doubles.ScopedReceipt,
        [
            (_doubles.ScopedCustomer, {"tenant": 1, "id": 7}),
            (_doubles.ScopedCustomer, {"tenant": 2, "id": 7}),
            (_doubles.ScopedReceipt, {"tenant": 1, "customer_id": 7}),
            (_doubles.ScopedReceipt, {"tenant": 2, "customer_id": 7}),
        ],
        metadata=warehouse_metadata,
    )


@pytest.fixture
async def scoped_requests(seeded_relations: _doubles.SeededRelations) -> None:
    await seeded_relations.seed(
        _doubles.ScopedRequest,
        [
            (_doubles.ScopedCustomer, {"tenant": 1, "id": 2}),
            (_doubles.ScopedCustomer, {"tenant": 1, "id": 5}),
            (_doubles.ScopedCustomer, {"tenant": 2, "id": 11}),
            (_doubles.ScopedCustomer, {"tenant": 3, "id": 2}),
            (_doubles.ScopedRequest, {"tenant": 1, "requester_id": 2, "approver_id": 5}),
        ],
    )


@pytest.fixture
async def node_rows(seeded_relations: _doubles.SeededRelations) -> None:
    await seeded_relations.seed(
        _doubles.Node,
        [
            (_doubles.Node, {"id": 1, "parent_id": 2}),
            (_doubles.Node, {"id": 2}),
            (_doubles.Node, {"id": 3, "parent_id": 1}),
        ],
    )


@pytest.fixture
def compiled_record(_clean_registry: None) -> CoreModel:
    compile_all(_doubles._FqRecord)
    return get_compiled_core(_doubles._FqRecord)


@pytest.fixture
async def accounts(seeded_relations: _doubles.SeededRelations) -> None:
    await seeded_relations.seed(
        _doubles.AccountReceipt,
        [
            (_doubles.Account, {"id": 1}),
            (_doubles.Account, {"id": 2}),
            (_doubles.AccountReceipt, {"tenant": 1}),
        ],
    )


@pytest.fixture
async def memberships(seeded_relations: _doubles.SeededRelations) -> None:
    await seeded_relations.seed(
        _doubles.ScopedGroup,
        [
            (_doubles.ScopedGroup, {"tenant": 1, "code": 29}),
            (_doubles.ScopedGroup, {"tenant": 2, "code": 29}),
            (_doubles.ScopedCustomer, {"tenant": 1, "id": 7}),
            (_doubles.ScopedCustomer, {"tenant": 2, "id": 5}),
            (_doubles.ScopedCustomer, {"tenant": 2, "id": 7}),
            (_doubles.ScopedMembership, {"tenant": 2, "group_code": 29, "customer_id": 7}),
        ],
        _doubles.ScopedMembership,
    )


@pytest.fixture
async def unscoped_group(seeded_relations: _doubles.SeededRelations) -> None:
    await seeded_relations.seed(_doubles.Group, [], _doubles.GroupMembership)


@pytest.fixture
def approver_relations() -> tuple[RelationResolver, ...]:
    customer = compile_model(_doubles.Customer).__table__
    request = compile_model(_doubles.Request).__table__
    request.append_constraint(ForeignKeyConstraint(["approver_id"], ["customers.alternate_id"]))
    compilation = make(
        _Compilation,
        metadata=get_metadata(),
        model_tables={
            _doubles.Customer: customer,
            _doubles.Request: request,
            _doubles.RequestByAlternateApprover: request,
        },
    )
    return tuple(
        RelationResolver(
            compilation=compilation,
            owner=model,
            name="approver",
            relation=make(ModelDeclaration, model=model).relations["approver"],
            hint=_doubles.Customer | None,
        )
        for model in (_doubles.Request, _doubles.RequestByAlternateApprover)
    )


@pytest.fixture
def sql_repository_for(
    relation_session: AsyncSession,
) -> Callable[[type[BaseModel]], SQLAlchemyRepository[Any, int]]:
    @asynccontextmanager
    async def operation_session(*, write: bool) -> AsyncIterator[AsyncSession]:
        assert write
        yield relation_session

    def build(model: type[BaseModel]) -> SQLAlchemyRepository[Any, int]:
        return SQLAlchemyRepository(
            session_manager=cast(
                Any, SimpleNamespace(metadata=get_metadata(), operation_session=operation_session)
            ),
            model=model,
            cursor_codec=CursorCodec(signing="ephemeral"),
        )

    return build


@pytest.fixture
def mongo_relation_repository() -> MongoRepository[_doubles.ScopedReceipt, int]:
    return MongoRepository(
        _doubles.ScopedReceipt, FakeCollection(), cursor_codec=CursorCodec(signing="ephemeral")
    )


@pytest.fixture(
    params=[
        pytest.param("sqlalchemy", id="sqlalchemy"),
        pytest.param("mongo", id="mongo"),
        pytest.param("dynamodb", id="dynamodb"),
        pytest.param("memory", id="memory"),
    ]
)
def scope_only_repository(
    request: pytest.FixtureRequest,
    accounts: None,
    sql_repository_for: Callable[[type[BaseModel]], SQLAlchemyRepository[Any, int]],
    mocked_aws: None,
) -> Any:
    model = _doubles.AccountReceipt
    match request.param:
        case "sqlalchemy":
            return sql_repository_for(model)
        case "mongo":
            return MongoRepository(
                model, FakeCollection(), cursor_codec=CursorCodec(signing="ephemeral")
            )
        case "dynamodb":
            client = moto_client("dynamodb")
            client.create_table(
                TableName="account_receipts",
                KeySchema=[{"AttributeName": "tenant", "KeyType": "HASH"}],
                AttributeDefinitions=[{"AttributeName": "tenant", "AttributeType": "N"}],
                BillingMode="PAY_PER_REQUEST",
            )
            return DynamoDBRepository(client, "account_receipts", model)
        case _:
            return InMemoryRepository(model)


@pytest.fixture
def tagged_request() -> _doubles.TaggedRequest:
    return make(_doubles.TaggedRequest, id=91, requester_id=2, approver_id=2)


@pytest.fixture
def dynamo_request_table(mocked_aws: None) -> MotoTable:
    return MotoTable.create(moto_client("dynamodb"), "requests")


@pytest.fixture
def dynamo_relation_repository(
    dynamo_request_table: MotoTable,
) -> DynamoDBRepository[_doubles.Request, int]:
    return DynamoDBRepository(
        dynamo_request_table.client, dynamo_request_table.name, _doubles.Request
    )


@pytest.fixture
def memory_relation_batch() -> tuple[_doubles.Request, _doubles.Request]:
    return (
        make(_doubles.Request, id=1),
        make(_doubles.Request, id=2, approver=make(_doubles.Customer)),
    )


@pytest.fixture
def memory_creator() -> _doubles.RequestCreator:
    return _doubles.RequestCreator()


@pytest.fixture
def memory_relation_repository(
    memory_creator: _doubles.RequestCreator,
) -> InMemoryRepository[_doubles.Request]:
    return InMemoryRepository(_doubles.Request, creator=memory_creator)


@pytest.fixture(
    params=[
        pytest.param({}, id="default"),
        pytest.param({"creator": lambda row, _: row}, id="custom"),
    ]
)
def memory_assignment_repository(
    request: pytest.FixtureRequest,
) -> InMemoryRepository[_doubles.Assignment]:
    return InMemoryRepository(_doubles.Assignment, **request.param)
