"""An engine whose sources every company shares and only reads."""

from __future__ import annotations

from loom.core.model import BaseModel, ColumnField, Privilege
from loom.core.model.types import Integer, Text


class Source(BaseModel):
    __tablename__ = "sources"
    __privileges__ = {"readers": frozenset({Privilege.SELECT})}
    id: int = ColumnField(Integer, primary_key=True)
    label: str = ColumnField(Text)
