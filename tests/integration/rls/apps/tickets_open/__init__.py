"""Tickets before they belong to a company: one global table."""

from __future__ import annotations

from loom.core.model import BaseModel, ColumnField, Privilege
from loom.core.model.types import Integer


class Ticket(BaseModel):
    __tablename__ = "tickets"
    __privileges__ = {"readers": frozenset({Privilege.SELECT})}
    id: int = ColumnField(Integer, primary_key=True, autoincrement=True)
