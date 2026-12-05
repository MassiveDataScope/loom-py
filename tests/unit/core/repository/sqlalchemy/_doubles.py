"""Models and doubles for this test package."""

from __future__ import annotations

import itertools

import msgspec

from loom.core.command import Command
from loom.core.model import BaseModel, ColumnField, ServerDefault

_token_counter = itertools.count(1)


def _next_token() -> str:
    return f"tok-{next(_token_counter)}"


class _Item(BaseModel):
    __tablename__ = "bulk_items"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    sku: str = ColumnField(length=32, unique=True)
    qty: int = ColumnField(default=0)
    note: str | None = ColumnField(nullable=True, default=None)
    token: str = ColumnField(length=32, default=_next_token)
    created_at: str = ColumnField(length=32, server_default=ServerDefault.NOW)


class _Asset(BaseModel):
    __tablename__ = "default_assets"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    name: str = ColumnField(length=32)
    fields_present: list[str] = ColumnField()
    rank: int = ColumnField()


class _OffsetRow(BaseModel):
    __tablename__ = "offset_rows"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    rank: int = ColumnField()


class _CreateRow(Command, frozen=True):
    rank: int


_RANKS = [1, 2, 2, 3, 3]


class _Row(BaseModel):
    __tablename__ = "store_session_rows"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    name: str = ColumnField(length=32, unique=True)


class _Badge(BaseModel):
    __tablename__ = "unset_badges"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    label: str | msgspec.UnsetType = msgspec.UNSET
    note: str | None | msgspec.UnsetType = msgspec.UNSET
