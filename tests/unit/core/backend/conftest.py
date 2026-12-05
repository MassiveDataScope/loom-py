"""Fixtures for backend compiler tests."""

from collections.abc import Generator

import pytest
from sqlalchemy import event
from sqlalchemy.orm import Mapper

from loom.stores.sqlalchemy.schema import reset_registry
from tests.unit.core.backend._doubles import ParentFactory


@pytest.fixture
def _clean_registry() -> Generator[None, None, None]:
    reset_registry()
    yield
    reset_registry()


@pytest.fixture
def parent_for() -> ParentFactory:
    return ParentFactory()


@pytest.fixture
def mapped_classes() -> Generator[list[type], None, None]:
    classes: list[type] = []

    def record(mapper: Mapper, mapped: type) -> None:
        classes.append(mapped)

    event.listen(Mapper, "after_mapper_constructed", record)
    try:
        yield classes
    finally:
        event.remove(Mapper, "after_mapper_constructed", record)


@pytest.fixture
def interrupt_mapping() -> Generator[None, None, None]:
    def interrupt(mapper: Mapper, mapped: type) -> None:
        raise KeyboardInterrupt("mapping interrupted")

    event.listen(Mapper, "after_mapper_constructed", interrupt, once=True)
    try:
        yield
    finally:
        event.remove(Mapper, "after_mapper_constructed", interrupt)
