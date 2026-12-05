"""Fixtures for backend compiler tests."""

from collections.abc import AsyncIterator, Generator
from functools import partial
from typing import Any, cast

import pytest
from sqlalchemy import MetaData, event
from sqlalchemy.exc import InvalidRequestError
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.orm import Mapper, ORMExecuteState
from sqlalchemy.sql import Select

from loom.core.errors import InvalidUse
from loom.stores.sqlalchemy.core_model import CoreModel
from loom.stores.sqlalchemy.schema import (
    compile_all,
    get_compiled,
    get_compiled_core,
    get_metadata,
    reset_registry,
)
from tests.unit.core.backend._doubles import Child, OtherChild, ParentFactory


@pytest.fixture
def _clean_registry() -> Generator[None, None, None]:
    reset_registry()
    yield
    reset_registry()


@pytest.fixture
def parent_for() -> ParentFactory:
    return ParentFactory()


@pytest.fixture
def compilation_metadata() -> MetaData:
    metadata = MetaData()
    compile_all(Child, metadata=metadata)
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
    try:
        async with AsyncSession(engine) as session:
            yield session
    finally:
        await engine.dispose()


@pytest.fixture
def reenter_compilation(request: pytest.FixtureRequest) -> Generator[None, None, None]:
    metadata = get_metadata()

    action = getattr(request, "param", partial(compile_all, OtherChild))
    attempted = False

    def reenter(mapper: Mapper, mapped: type) -> None:
        nonlocal attempted
        if (
            not attempted
            and mapper.local_table.metadata is metadata
            and mapped.__struct_cls__ is Child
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
        compile_all(Child)
    return get_metadata()


@pytest.fixture
def refused_mapping_metadata(compilation_metadata: MetaData, parent_for: ParentFactory) -> MetaData:
    rejected = parent_for("children.parent_id", back_populates="missing")
    with pytest.raises(InvalidRequestError, match=r"has no property 'missing'"):
        compile_all(OtherChild, rejected, metadata=compilation_metadata)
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


class SeededRelations:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def seed(
        self, model: type, rows: list[tuple[type, dict[str, int | None]]], *other_models: type
    ) -> tuple[CoreModel, Any]:
        compile_all(model, *other_models)
        await self.session.run_sync(lambda session: get_metadata().create_all(session.connection()))
        for row_model, columns in rows:
            mapped = cast(Any, get_compiled(row_model))
            self.session.add(mapped(**columns))
        await self.session.flush()
        self.session.expunge_all()
        return cast(CoreModel, get_compiled_core(model)), get_compiled(model)


@pytest.fixture
def seeded_relations(relation_session: AsyncSession, _clean_registry: None) -> SeededRelations:
    return SeededRelations(relation_session)


@pytest.fixture
async def assignment_rows(seeded_relations: SeededRelations) -> CoreModel:
    from tests.unit.core.backend.test_backend_compiler import (
        AssignedDetail,
        AssignedItem,
        Assignment,
        AssignmentLink,
    )

    core, _ = await seeded_relations.seed(
        Assignment,
        [
            (Assignment, {"id": 1, "code": 29}),
            (Assignment, {"id": 29, "code": 40}),
            (AssignedItem, {"id": 5, "owner_code": 29}),
            (AssignedItem, {"id": 8, "owner_code": None}),
            (AssignedDetail, {"id": 5, "owner_code": 29}),
            (AssignmentLink, {"id": 2, "owner_code": 29, "item_id": 5}),
        ],
        AssignmentLink,
    )
    return core


@pytest.fixture
async def scoped_requests(seeded_relations: SeededRelations) -> tuple[CoreModel, Any, Any]:
    from tests.unit.core.backend.test_backend_compiler import ScopedCustomer, ScopedRequest

    core, mapped = await seeded_relations.seed(
        ScopedRequest,
        [
            (ScopedCustomer, {"tenant": 1, "id": 2}),
            (ScopedCustomer, {"tenant": 1, "id": 5}),
            (ScopedCustomer, {"tenant": 1, "id": 7}),
            (ScopedCustomer, {"tenant": 2, "id": 2}),
            (ScopedCustomer, {"tenant": 2, "id": 5}),
            (ScopedRequest, {"tenant": 1, "requester_id": 2, "approver_id": 5}),
        ],
    )
    return core, mapped, get_compiled(ScopedCustomer)


@pytest.fixture
async def node_rows(seeded_relations: SeededRelations) -> tuple[CoreModel, Any]:
    from tests.unit.core.backend.test_backend_compiler import Node

    return await seeded_relations.seed(
        Node,
        [(Node, {"id": 2}), (Node, {"id": 1, "parent_id": 2}), (Node, {"id": 3, "parent_id": 1})],
    )
