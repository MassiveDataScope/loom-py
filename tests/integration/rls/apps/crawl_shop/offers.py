"""The shop's offers, each of an engine source."""

from __future__ import annotations

from loom.core.model import BaseModel, ColumnField, Privilege
from loom.core.model.types import Integer, Text


class Offer(BaseModel):
    __tablename__ = "offers"
    __privileges__ = {"readers": frozenset({Privilege.SELECT})}
    id: int = ColumnField(Integer, primary_key=True)
    source_id: int = ColumnField(Integer, foreign_key="sources.id")
    note: str = ColumnField(Text)
