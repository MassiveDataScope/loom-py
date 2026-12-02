"""Doubles shared by more than one core unit-test package."""

from __future__ import annotations

from loom.core.model import ColumnFieldSpec
from loom.core.model.audited import Audited
from loom.core.model.base import BaseModel
from loom.core.model.introspection import PartialKind
from loom.core.model.privilege import Privilege
from loom.core.model.types import Boolean, Integer, Text


class AcmeClock:
    pass


class IOrderRepo:
    pass


class FakeOrderRepo(IOrderRepo):
    pass


class AcmeNote:
    """Empty stand-in shared by introspection and projection descriptor tests."""


class Catalog(BaseModel):
    __tablename__ = "catalog"
    __privileges__ = {"readers": frozenset({Privilege.SELECT})}
    id: int = ColumnFieldSpec.column(Integer, primary_key=True)


class Note(BaseModel, Audited):
    __tablename__ = "notes"
    id: int = ColumnFieldSpec.column(Integer, primary_key=True)
    body: str = ColumnFieldSpec.column(Text)


class Plain(BaseModel):
    __tablename__ = "plain"
    id: int = ColumnFieldSpec.column(Integer, primary_key=True)


def partial_index_model(kind: PartialKind, declared: object, **extra: object) -> type:
    """A model ``Partial`` (``id``, ``is_owner``) whose *kind* attribute holds *declared*."""
    namespace: dict[str, object] = {
        "__tablename__": "partial",
        kind: declared,
        "__annotations__": {"id": int, "is_owner": bool},
        "id": ColumnFieldSpec.column(Integer, primary_key=True),
        "is_owner": ColumnFieldSpec.column(Boolean),
        **extra,
    }
    return type("Partial", (BaseModel,), namespace)
