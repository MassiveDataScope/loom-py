from __future__ import annotations

from loom.core.model import BaseModel, ColumnFieldSpec
from loom.core.model.types import Integer, Text


class Widget(BaseModel):
    __tablename__ = "widgets"
    id: int = ColumnFieldSpec.column(Integer, primary_key=True)
    name: str = ColumnFieldSpec.column(Text)


class Gadget(BaseModel):
    __tablename__ = "gadgets"
    __store__ = "audit"
    id: int = ColumnFieldSpec.column(Integer, primary_key=True)
