"""Fixtures for backend compiler tests."""

from collections.abc import AsyncIterator, Generator

import pytest
from sqlalchemy import MetaData, event
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.orm import Mapper, ORMExecuteState
from sqlalchemy.sql import Select

from loom.stores.sqlalchemy.schema import compile_all, get_metadata, reset_registry
from tests.unit.core.backend._doubles import Child, ParentFactory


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

    def reenter(mapper: Mapper, mapped: type) -> None:
        if mapper.local_table.metadata is metadata and mapped.__struct_cls__ is Child:
            request.param()

    event.listen(Mapper, "after_mapper_constructed", reenter)
    try:
        yield
    finally:
        event.remove(Mapper, "after_mapper_constructed", reenter)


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
