"""An engine package that ships its tables: one row-scoped, one not."""

from __future__ import annotations

from loom.core.model import BaseModel, ColumnField, Privilege, RowScoped, ScopedField
from loom.core.model.types import Integer, Text

_PRIVILEGES = {
    "readers": frozenset({Privilege.SELECT}),
    "writers": frozenset({Privilege.INSERT, Privilege.UPDATE, Privilege.DELETE}),
}


class Source(BaseModel):
    __tablename__ = "sources"
    __privileges__ = _PRIVILEGES
    id: int = ColumnField(Integer, primary_key=True)
    label: str = ColumnField(Text)


class Job(BaseModel, RowScoped):
    __tablename__ = "jobs"
    __privileges__ = frozenset(Privilege)
    company: str = ScopedField(Text, primary_key=True, scope="company", boundary=True)
    id: int = ColumnField(Integer, primary_key=True)
