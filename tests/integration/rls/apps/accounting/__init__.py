"""Synthetic accounting product, protected without a guard.

Invoices belong to a company, which is the boundary, and within it to a
subsidiary and a department; tax rates are global.
"""

from __future__ import annotations

from loom.core.model import BaseModel, ColumnField, Privilege, RowScoped, ScopedField
from loom.core.model.types import Integer, Text

SCOPE_BINDINGS = {
    "company": "identity.company",
    "subsidiary": "identity.subsidiary",
    "department": "identity.department",
}


class Invoice(BaseModel, RowScoped):
    __tablename__ = "invoices"
    company: str = ScopedField(Text, primary_key=True, scope="company", boundary=True)
    subsidiary: str = ScopedField(Text, scope="subsidiary")
    department: str = ScopedField(Text, scope="department")
    id: int = ColumnField(Integer, primary_key=True, autoincrement=True)
    status: str = ColumnField(Text)
    total: int = ColumnField(Integer)
    iban: str = ColumnField(Text)


class TaxRate(BaseModel):
    __tablename__ = "tax_rates"
    __privileges__ = {"readers": frozenset({Privilege.SELECT})}
    id: int = ColumnField(Integer, primary_key=True, autoincrement=True)
    percent: int = ColumnField(Integer)
