"""Synthetic product: one audited table and no scoped one."""

from __future__ import annotations

from loom.core.model import Audited, BaseModel, ColumnField
from loom.core.model.types import Integer, Text

SCHEMA = "audit_only"
SCOPE_BINDINGS: dict[str, str] = {}


class Receipt(BaseModel, Audited):
    __tablename__ = "receipts"
    id: int = ColumnField(Integer, primary_key=True, autoincrement=True)
    note: str = ColumnField(Text)


MODELS = (Receipt,)
