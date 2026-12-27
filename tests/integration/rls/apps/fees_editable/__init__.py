"""One global table: a fee the writers add and change."""

from __future__ import annotations

from loom.core.model import BaseModel, ColumnField, Privilege
from loom.core.model.types import Integer


class Fee(BaseModel):
    __tablename__ = "fees"
    __privileges__ = {
        "readers": frozenset({Privilege.SELECT}),
        "writers": frozenset({Privilege.INSERT, Privilege.UPDATE}),
    }
    id: int = ColumnField(Integer, primary_key=True, autoincrement=True)
    amount: int = ColumnField(Integer)
