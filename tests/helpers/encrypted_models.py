"""Models with an encrypted column, for the backends and sinks that must refuse or hide it."""

from __future__ import annotations

from loom.core.model import BaseModel, ColumnField, EncryptedField


class AcmeSealedAccount(BaseModel):
    """A row with one encrypted column."""

    __tablename__ = "acme_sealed_accounts"

    id: str = ColumnField(primary_key=True)
    iban: str = EncryptedField()


class AcmeSealedArchive(BaseModel):
    """Holds accounts, and so their encrypted column, inside one value."""

    __tablename__ = "acme_sealed_archives"

    id: str = ColumnField(primary_key=True)
    accounts: list[AcmeSealedAccount] = ColumnField()
