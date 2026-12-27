"""A shop with a table that points to the engine's and a row-scoped one."""

from __future__ import annotations

from loom.core.model import BaseModel, ColumnField, Privilege, RowScoped, ScopedField
from loom.core.model.types import Integer, Text


class Offer(BaseModel):
    __tablename__ = "offers"
    __privileges__ = {"readers": frozenset({Privilege.SELECT})}
    id: int = ColumnField(Integer, primary_key=True)
    source_id: int = ColumnField(Integer, foreign_key="sources.id")
    note: str = ColumnField(Text)


class Basket(BaseModel, RowScoped):
    __tablename__ = "baskets"
    company: str = ScopedField(Text, primary_key=True, scope="company", boundary=True)
    id: int = ColumnField(Integer, primary_key=True)
