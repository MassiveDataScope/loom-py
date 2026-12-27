"""One global table: a fee neither group may use."""

from __future__ import annotations

from loom.core.model import BaseModel, ColumnField
from loom.core.model.types import Integer


class Fee(BaseModel):
    __tablename__ = "fees"
    __privileges__ = {}
    id: int = ColumnField(Integer, primary_key=True, autoincrement=True)
    amount: int = ColumnField(Integer)
