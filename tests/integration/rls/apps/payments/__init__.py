"""Payments partitioned by month, next to the accounting product, without a guard."""

from __future__ import annotations

import datetime as dt

from loom.core.model import BaseModel, ColumnField, RowScoped, ScopedField
from loom.core.model.types import DateTime, Integer, Text


class Payment(BaseModel, RowScoped):
    __tablename__ = "payments"
    __partition_by__ = ("RANGE", "paid_on")
    company: str = ScopedField(Text, primary_key=True, scope="company", boundary=True)
    paid_on: dt.datetime = ColumnField(DateTime(), primary_key=True)
    id: int = ColumnField(Integer, primary_key=True)
    department: str = ColumnField(Text)
