"""Doubles shared by the Mongo repository unit tests."""

from __future__ import annotations

from loom.core.model import BaseModel, ColumnFieldSpec


class Counter(BaseModel):
    __tablename__ = "counters"

    id: int = ColumnFieldSpec.column(primary_key=True, autoincrement=True)
    value: int = ColumnFieldSpec.column()
