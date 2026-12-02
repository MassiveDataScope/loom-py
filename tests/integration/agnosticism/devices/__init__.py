"""Synthetic product 5: rows scoped by an owner, holding a binary value and a network address."""

from __future__ import annotations

import msgspec

from loom.core.model import BaseModel, Bytes, ColumnFieldSpec, Postgres, RowScoped
from loom.core.model.types import Integer, String

SCHEMA = "devices"
SCOPE_BINDINGS = {"owner": "identity.subject"}


class Device(BaseModel, RowScoped):
    __tablename__ = "devices"
    id: int = ColumnFieldSpec.column(Integer, primary_key=True, autoincrement=True)
    owner_id: str = ColumnFieldSpec.scoped(String(36), primary_key=True, scope="owner")
    fingerprint: bytes = ColumnFieldSpec.column(Bytes)
    address: str = ColumnFieldSpec.column(Postgres.INET)


class RegisterDevice(msgspec.Struct, kw_only=True):
    owner_id: str
    fingerprint: bytes
    address: str


MODELS = (Device,)
