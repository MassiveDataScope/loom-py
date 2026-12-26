"""Synthetic product 5: rows scoped by an owner, holding a binary value and a network address.

Its gateways are bounded by a UUID owner and also read by zone.
"""

from __future__ import annotations

from uuid import UUID

import msgspec

from loom.core.model import BaseModel, Bytes, ColumnField, Postgres, RowScoped, ScopedField, Uuid
from loom.core.model.types import Integer, String

SCHEMA = "devices"
SCOPE_BINDINGS = {"owner": "identity.subject", "zone": "identity.tenant"}


class Device(BaseModel, RowScoped):
    __tablename__ = "devices"
    id: int = ColumnField(Integer, primary_key=True, autoincrement=True)
    owner_id: str = ScopedField(String(36), primary_key=True, scope="owner")
    fingerprint: bytes = ColumnField(Bytes)
    address: str = ColumnField(Postgres.INET)


class Gateway(BaseModel, RowScoped):
    __tablename__ = "gateways"
    zone: str = ScopedField(String(36), scope="zone", on="read")
    owner_id: UUID = ScopedField(Uuid, primary_key=True, scope="owner")
    id: int = ColumnField(Integer, primary_key=True, autoincrement=True)


class RegisterDevice(msgspec.Struct, kw_only=True):
    owner_id: str
    fingerprint: bytes
    address: str


MODELS = (Device, Gateway)
