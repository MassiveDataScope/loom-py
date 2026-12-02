"""Synthetic product: audited rows, scoped and unscoped, plus one table that is not audited.

``Account`` is scoped by tenant, audited, excludes ``internal_note`` and has a
credential column (``api_token``) the audit log never writes. ``Memo`` is
audited without scopes. ``Draft`` is neither, and must cost nothing.
"""

from __future__ import annotations

import datetime as dt

from loom.core.model import READ_WRITE, Audited, BaseModel, ColumnFieldSpec, RowScoped
from loom.core.model.types import Boolean, DateTime, Integer, String, Text

SCHEMA = "bookkeeping"
SCOPE_BINDINGS = {"tenant": "identity.subject"}


class Account(BaseModel, RowScoped, Audited):
    __tablename__ = "accounts"
    __audit_exclude__ = frozenset({"internal_note"})
    tenant: str = ColumnFieldSpec.scoped(String(36), primary_key=True, scope="tenant")
    id: int = ColumnFieldSpec.column(Integer, primary_key=True, autoincrement=True)
    name: str = ColumnFieldSpec.column(Text)
    email: str = ColumnFieldSpec.column(Text)
    balance: int = ColumnFieldSpec.column(Integer, default=0)
    currency: str = ColumnFieldSpec.column(String(3), default="EUR")
    active: bool = ColumnFieldSpec.column(Boolean, default=True)
    opened_at: dt.datetime | None = ColumnFieldSpec.column(DateTime(), nullable=True)
    internal_note: str = ColumnFieldSpec.column(Text, default="")
    api_token: str = ColumnFieldSpec.column(Text, default="")


class Memo(BaseModel, Audited):
    __tablename__ = "memos"
    __privileges__ = {"writers": READ_WRITE}
    id: int = ColumnFieldSpec.column(Integer, primary_key=True, autoincrement=True)
    body: str = ColumnFieldSpec.column(Text)


class Draft(BaseModel):
    __tablename__ = "drafts"
    __privileges__ = {"writers": READ_WRITE}
    id: int = ColumnFieldSpec.column(Integer, primary_key=True, autoincrement=True)
    body: str = ColumnFieldSpec.column(Text)


MODELS = (Account, Memo, Draft)
