"""Synthetic product: audited, row-scoped invoices with encrypted columns and a composite key."""

from __future__ import annotations

from loom.core.model import (
    Audited,
    BaseModel,
    ColumnField,
    EncryptedField,
    RowScoped,
    ScopedField,
)
from loom.core.model.types import Integer, Text

SCHEMA = "sealed_invoices"
SCOPE_BINDINGS: dict[str, str] = {"tenant": "identity.tenant"}


class Invoice(BaseModel, RowScoped, Audited):
    """Numbered within a series, so no single key column orders a tenant's rows."""

    __tablename__ = "invoices"
    tenant_id: str = ScopedField(Text, primary_key=True, scope="tenant")
    series: str = ColumnField(Text, primary_key=True)
    number: int = ColumnField(Integer, primary_key=True)
    iban: str = EncryptedField()
    notes: str | None = EncryptedField(default=None)


MODELS = (Invoice,)
