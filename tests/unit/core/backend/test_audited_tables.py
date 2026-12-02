"""The tables an ``Audited`` model compiles into."""

from __future__ import annotations

import pytest
from sqlalchemy import MetaData

from loom.core.config import ConfigError
from loom.core.model import Audited, BaseModel, ColumnFieldSpec, RowScoped
from loom.core.model.audited import AuditedTable
from loom.core.model.types import Integer, Text
from loom.stores.sqlalchemy.schema import audited_tables, compile_all
from tests.unit.core.doubles import Note, Plain


class Invoice(BaseModel, RowScoped, Audited):
    __tablename__ = "invoices"
    __audit_exclude__ = frozenset({"notes_blob"})
    tenant: int = ColumnFieldSpec.scoped(Integer, primary_key=True, scope="tenant")
    id: int = ColumnFieldSpec.column(Integer, primary_key=True)
    amount: int = ColumnFieldSpec.column(Integer)
    notes_blob: str = ColumnFieldSpec.column(Text)
    api_token: str = ColumnFieldSpec.column(Text)


def _compiled(*models: type) -> MetaData:
    metadata = MetaData()
    compile_all(*models, metadata=metadata)
    return metadata


class TestAuditedTables:
    def test_audited_model_compiles_its_key_and_exclusions(self) -> None:
        audited = audited_tables(_compiled(Invoice))

        assert audited == {
            (None, "invoices"): AuditedTable(
                schema=None,
                name="invoices",
                key_columns=("tenant", "id"),
                excluded=frozenset({"notes_blob", "api_token"}),
            )
        }

    def test_secret_columns_are_excluded_without_being_declared(self) -> None:
        audited = audited_tables(_compiled(Invoice))

        assert "api_token" in audited[(None, "invoices")].excluded

    def test_audited_table_without_scopes_is_audited(self) -> None:
        audited = audited_tables(_compiled(Note))

        assert audited[(None, "notes")].excluded == frozenset()

    def test_unmarked_model_is_not_audited(self) -> None:
        assert audited_tables(_compiled(Plain)) == {}

    def test_excluding_a_column_that_does_not_exist_is_refused(self) -> None:
        class Typo(BaseModel, Audited):
            __tablename__ = "typo"
            __audit_exclude__ = frozenset({"bodyy"})
            id: int = ColumnFieldSpec.column(Integer, primary_key=True)
            body: str = ColumnFieldSpec.column(Text)

        with pytest.raises(ConfigError, match=r"excludes unknown columns"):
            _compiled(Typo)

    def test_excluding_a_primary_key_column_is_refused(self) -> None:
        class KeyExcluded(BaseModel, Audited):
            __tablename__ = "key_excluded"
            __audit_exclude__ = frozenset({"id"})
            id: int = ColumnFieldSpec.column(Integer, primary_key=True)

        with pytest.raises(ConfigError, match=r"cannot exclude a primary-key column"):
            _compiled(KeyExcluded)

    def test_a_secret_primary_key_is_refused(self) -> None:
        class Keys(BaseModel, Audited):
            __tablename__ = "keys"
            api_key: str = ColumnFieldSpec.column(Text, primary_key=True)

        with pytest.raises(ConfigError, match=r"cannot exclude a primary-key column"):
            _compiled(Keys)
