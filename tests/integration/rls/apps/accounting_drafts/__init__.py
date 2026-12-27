"""A scoped table the accounting product later drops, model and all."""

from __future__ import annotations

from loom.core.model import BaseModel, ColumnField, RowScoped, ScopedField
from loom.core.model.types import Integer, Text


class Draft(BaseModel, RowScoped):
    __tablename__ = "drafts"
    company: str = ScopedField(Text, primary_key=True, scope="company")
    id: int = ColumnField(Integer, primary_key=True, autoincrement=True)
