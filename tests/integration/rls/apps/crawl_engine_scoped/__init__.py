"""The engine's next release: each company has its own sources."""

from __future__ import annotations

from loom.core.model import BaseModel, ColumnField, RowScoped, ScopedField
from loom.core.model.types import Integer, Text


class Source(BaseModel, RowScoped):
    __tablename__ = "sources"
    company: str = ScopedField(Text, primary_key=True, scope="company", boundary=True)
    id: int = ColumnField(Integer, primary_key=True)
    label: str = ColumnField(Text)
