"""What a company watches, partitioned by day."""

from __future__ import annotations

import datetime as dt

from loom.core.model import BaseModel, ColumnField, Privilege, RowScoped, ScopedField
from loom.core.model.types import DateTime, Integer, Text


class Watch(BaseModel, RowScoped):
    __tablename__ = "watches"
    __partition_by__ = ("RANGE", "seen_on")
    __privileges__ = frozenset(Privilege)
    company: str = ScopedField(Text, primary_key=True, scope="company", boundary=True)
    seen_on: dt.datetime = ColumnField(DateTime(), primary_key=True)
    id: int = ColumnField(Integer, primary_key=True)
