"""The drafts once each one names the invoice of its company."""

from __future__ import annotations

from loom.core.model import BaseModel, ColumnField, RowScoped, ScopedField
from loom.core.model.types import Integer, Text


class Draft(BaseModel, RowScoped):
    __tablename__ = "drafts"
    company: str = ScopedField(Text, primary_key=True, scope="company")
    id: int = ColumnField(Integer, primary_key=True, autoincrement=True, foreign_key="invoices.id")
