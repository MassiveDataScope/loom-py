"""A shop whose row-scoped table points to an engine table every company shares."""

from __future__ import annotations

from loom.core.model import BaseModel, ColumnField, RowScoped, ScopedField
from loom.core.model.types import Integer, Text


class Pin(BaseModel, RowScoped):
    __tablename__ = "pins"
    company: str = ScopedField(Text, primary_key=True, scope="company", boundary=True)
    id: int = ColumnField(Integer, primary_key=True)
    source_id: int = ColumnField(Integer, foreign_key="sources.id")
