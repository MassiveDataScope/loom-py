"""Compiling a composite-key model refuses the loads that group rows by one key column."""

from __future__ import annotations

from collections.abc import Generator, Sequence
from typing import Any

import pytest

from loom.core.model import (
    BaseModel,
    Cardinality,
    ColumnFieldSpec,
    LoomStruct,
    ProjectionField,
    RelationField,
)
from loom.stores.sqlalchemy.schema import compile_all, get_compiled, reset_registry


class _CustomerOut(LoomStruct):
    id: int
    name: str


class AcmeCompositeCustomer(BaseModel):
    __tablename__ = "ck_customers"
    id: int = ColumnFieldSpec.column(primary_key=True)
    name: str = ColumnFieldSpec.column(length=16)


class _Ticket(BaseModel):
    __tablename__ = "ck_tickets"
    account_id: int = ColumnFieldSpec.column(primary_key=True)
    id: int = ColumnFieldSpec.column(primary_key=True)
    customer_id: int = ColumnFieldSpec.column(foreign_key="ck_customers.id")
    customer: _CustomerOut | None = RelationField(
        foreign_key="ck_customers.id", cardinality=Cardinality.MANY_TO_ONE
    )


class _Child(BaseModel):
    __tablename__ = "ck_children"
    id: int = ColumnFieldSpec.column(primary_key=True)
    parent_id: int = ColumnFieldSpec.column(foreign_key="ck_parents.id")


class AcmeCompositeParent(BaseModel):
    __tablename__ = "ck_parents"
    account_id: int = ColumnFieldSpec.column(primary_key=True)
    id: int = ColumnFieldSpec.column(primary_key=True, unique=True)
    children: list[dict[str, object]] = RelationField(
        foreign_key="parent_id", cardinality=Cardinality.ONE_TO_MANY, profiles=("kids",)
    )


class _ByIdLoader:
    async def load_many(self, backend_context: Any, parent_ids: Sequence[object]) -> dict[Any, Any]:
        return {}


class _FirstLetterLoader:
    def load_from_object(self, obj: Any, row_context: dict[str, Any]) -> Any:
        return obj.name[:1]


class _Scored(BaseModel):
    __tablename__ = "ck_scored"
    account_id: int = ColumnFieldSpec.column(primary_key=True)
    id: int = ColumnFieldSpec.column(primary_key=True)
    score: int = ProjectionField(loader=_ByIdLoader(), default=0)


class _Named(BaseModel):
    __tablename__ = "ck_named"
    account_id: int = ColumnFieldSpec.column(primary_key=True)
    id: int = ColumnFieldSpec.column(primary_key=True)
    name: str = ColumnFieldSpec.column(length=16)
    initial: str = ProjectionField(loader=_FirstLetterLoader(), default="")


class _Author(BaseModel):
    __tablename__ = "ck_authors"
    id: int = ColumnFieldSpec.column(primary_key=True)
    books: list[dict[str, object]] = RelationField(
        foreign_key="author_id", cardinality=Cardinality.ONE_TO_MANY
    )


class AcmeCompositeBook(BaseModel):
    __tablename__ = "ck_books"
    id: int = ColumnFieldSpec.column(primary_key=True)
    author_id: int = ColumnFieldSpec.column(foreign_key="ck_authors.id")


@pytest.fixture(autouse=True)
def _clean_registry() -> Generator[None, None, None]:
    reset_registry()
    yield
    reset_registry()


class TestCompositeKeyRelations:
    @pytest.mark.parametrize(
        ("models", "message"),
        [
            (
                (AcmeCompositeCustomer, _Ticket),
                r"_Ticket has the composite primary key \(account_id, id\).*customer",
            ),
            (
                (_Child, AcmeCompositeParent),
                r"AcmeCompositeParent has the composite primary key \(account_id, id\).*children",
            ),
            ((_Scored,), r"_Scored has the composite primary key \(account_id, id\).*score"),
        ],
        ids=["many-to-one", "one-to-many", "backend-projection"],
    )
    def test_a_composite_key_model_refuses_backend_relations_and_projections(
        self, models: tuple[type, ...], message: str
    ) -> None:
        with pytest.raises(ValueError, match=rf"{message}.*by hand"):
            compile_all(*models)

    def test_a_composite_key_model_keeps_its_in_memory_projections(self) -> None:
        compile_all(_Named)

        assert get_compiled(_Named) is not None

    def test_a_single_key_model_with_relations_compiles(self) -> None:
        compile_all(_Author, AcmeCompositeBook)

        assert get_compiled(_Author) is not None
