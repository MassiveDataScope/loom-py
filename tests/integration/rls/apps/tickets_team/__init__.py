"""Tickets whose team is a scope within the company."""

from __future__ import annotations

from loom.core.model import BaseModel, ColumnField, RowScoped, ScopedField
from loom.core.model.types import Integer, Text


class Ticket(BaseModel, RowScoped):
    __tablename__ = "tickets"
    company: str = ScopedField(Text, primary_key=True, scope="company", boundary=True)
    team: str = ScopedField(Text, scope="department")
    id: int = ColumnField(Integer, primary_key=True, autoincrement=True)
