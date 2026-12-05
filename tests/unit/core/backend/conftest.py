"""Fixtures for backend compiler tests."""

from collections.abc import Generator
from typing import Any

import pytest
from sqlalchemy import MetaData

from loom.core.errors import InvalidType
from loom.core.model import BaseModel, Cardinality, ColumnField, RelationField
from loom.stores.sqlalchemy.schema import compile_all, reset_registry


@pytest.fixture
def _clean_registry() -> Generator[None, None, None]:
    reset_registry()
    yield
    reset_registry()


class Child(BaseModel):
    __tablename__ = "children"
    id: int = ColumnField(primary_key=True)
    parent_id: int = ColumnField(foreign_key="parents.id")


class ChildEvent(Child):
    pass


class OtherChild(Child):
    __tablename__ = "other_children"


class Parent(BaseModel):
    __tablename__ = "parents"
    id: int = ColumnField(primary_key=True)
    events: list[ChildEvent] = RelationField(
        foreign_key="children.parent_id", cardinality=Cardinality.ONE_TO_MANY
    )


class ParentFactory:
    def __call__(
        self,
        foreign_key: str,
        annotation: Any = list[dict[str, object]],
        *,
        cardinality: Cardinality = Cardinality.ONE_TO_MANY,
        secondary: str | None = None,
    ) -> type[BaseModel]:
        return type(
            "ParentRow",
            (BaseModel,),
            {
                "__tablename__": Parent.__tablename__,
                "__annotations__": {"id": int, "children": annotation},
                "id": ColumnField(primary_key=True),
                "children": RelationField(
                    foreign_key=foreign_key, cardinality=cardinality, secondary=secondary
                ),
            },
        )


parent_for = pytest.fixture(name="parent_for")(lambda: ParentFactory())


class CompilationFixtures:
    @staticmethod
    @pytest.fixture
    def refused_batch() -> MetaData:
        metadata = MetaData()
        compile_all(Child, metadata=metadata)

        with pytest.raises(InvalidType, match=r"Parent\.events targets ChildEvent"):
            compile_all(OtherChild, Parent, metadata=metadata)

        return metadata


refused_batch = CompilationFixtures.refused_batch
