"""A library without row-level security: unscoped tables only."""

from __future__ import annotations

from loom.core.model import BaseModel, ColumnField, OnDelete, Privilege
from loom.core.model.types import Integer, Text


class Shared(BaseModel):
    __privileges__ = {
        "readers": frozenset({Privilege.SELECT}),
        "writers": frozenset({Privilege.INSERT, Privilege.UPDATE, Privilege.DELETE}),
    }


class Shelf(Shared):
    __tablename__ = "shelves"
    id: int = ColumnField(Integer, primary_key=True, autoincrement=True)
    name: str = ColumnField(Text)


class Volume(Shared):
    __tablename__ = "volumes"
    id: int = ColumnField(Integer, primary_key=True)
    shelf_id: int = ColumnField(Integer, foreign_key="shelves.id", on_delete=OnDelete.CASCADE)
    title: str = ColumnField(Text)


class Ledger(BaseModel):
    __tablename__ = "ledgers"
    __privileges__ = {}
    id: int = ColumnField(Integer, primary_key=True)
