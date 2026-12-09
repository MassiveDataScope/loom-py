"""Fixtures for projection descriptor tests."""

from collections.abc import Iterator
from dataclasses import dataclass
from typing import Any

import pytest
from sqlalchemy import Column, Integer, MetaData, Table

from loom.core.model.enums import Cardinality
from loom.core.projection.loaders import _DESCRIPTOR_TYPES, projection_descriptor
from loom.stores.sqlalchemy.core_model import CoreRelationStep
from loom.stores.sqlalchemy.loaders import SqlProjection
from loom.testing import SampleFactory, make
from tests.unit.core.doubles import AcmeNote


class _RelationStepFactory(SampleFactory[CoreRelationStep]):
    __set_as_default_factory_for_type__ = True

    metadata = MetaData()
    owner_table = Table("orders", metadata, Column("id", Integer, primary_key=True))
    target_table = Table("notes", metadata, Column("order_id", Integer))
    attr = "notes"
    cardinality = Cardinality.ONE_TO_MANY
    target_cols = (target_table.c.order_id,)
    related_struct = AcmeNote
    owner_pk_col = "id"
    join_columns = ((owner_table.c.id, target_table.c.order_id),)


@pytest.fixture
def sql_projection() -> SqlProjection:
    return SqlProjection(make(CoreRelationStep))


@dataclass(frozen=True, slots=True)
class _UnbackedLoader:
    """A descriptor with no SQL-path factory, registered only for one test."""

    model: type
    via: str | None = None

    def build_memory_loader(self, relation: str) -> Any:
        return relation


@pytest.fixture
def unbacked_descriptor() -> Iterator[type[_UnbackedLoader]]:
    """Register :class:`_UnbackedLoader` for the duration of one test."""
    registered = list(_DESCRIPTOR_TYPES)
    try:
        yield projection_descriptor(_UnbackedLoader)
    finally:
        _DESCRIPTOR_TYPES[:] = registered
