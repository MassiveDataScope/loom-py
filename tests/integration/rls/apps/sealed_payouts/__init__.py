"""Payouts the accounting product adds, their account number encrypted."""

from __future__ import annotations

from loom.core.model import BaseModel, ColumnField, EncryptedField
from loom.core.model.types import Integer


class Payout(BaseModel):
    __tablename__ = "payouts"
    __privileges__ = {}
    id: int = ColumnField(Integer, primary_key=True, autoincrement=True)
    iban: str = EncryptedField()
