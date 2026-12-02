from __future__ import annotations

from sqlalchemy import Index, MetaData, UniqueConstraint

from loom.core.model import BaseModel, ColumnFieldSpec, Privilege, RowScoped, ScopeColumn
from loom.core.model.types import Integer, String, Text
from loom.stores.sqlalchemy.schema import compile_all, scoped_tables


class AcmeTableLedger(BaseModel, RowScoped):
    __tablename__ = "ledger"
    __unique__ = (("holder", "reference"),)
    __indexes__ = (("holder", "booked_on"),)
    holder: int = ColumnFieldSpec.scoped(Integer, primary_key=True, scope="holder")
    id: int = ColumnFieldSpec.column(Integer, primary_key=True, autoincrement=True)
    reference: str = ColumnFieldSpec.column(Text)
    booked_on: str = ColumnFieldSpec.column(Text)


class Readings(BaseModel, RowScoped):
    __tablename__ = "readings"
    __scope_privileges__ = frozenset({Privilege.SELECT})
    region: int = ColumnFieldSpec.scoped(Integer, primary_key=True, scope="region")
    id: int = ColumnFieldSpec.column(Integer, primary_key=True, autoincrement=True)
    editor: str = ColumnFieldSpec.scoped(String(36), scope="editor", on="write", elevable=True)


class Kinds(BaseModel):
    __tablename__ = "kinds"
    id: int = ColumnFieldSpec.column(Integer, primary_key=True)


class TestScopedTables:
    def test_declared_unique_becomes_a_unique_constraint_on_the_table(self) -> None:
        metadata = MetaData()

        compile_all(AcmeTableLedger, metadata=metadata)

        uniques = [
            tuple(col.name for col in constraint.columns)
            for constraint in metadata.tables["ledger"].constraints
            if isinstance(constraint, UniqueConstraint)
        ]
        assert uniques == [("holder", "reference")]

    def test_declared_indexes_become_indexes_on_the_table(self) -> None:
        metadata = MetaData()

        compile_all(AcmeTableLedger, metadata=metadata)

        indexes = [
            tuple(col.name for col in index.columns)
            for index in metadata.tables["ledger"].indexes
            if isinstance(index, Index) and not index.unique
        ]
        assert indexes == [("holder", "booked_on")]

    def test_scoped_tables_lists_every_marked_table_with_its_scopes_and_privileges(self) -> None:
        metadata = MetaData()

        compile_all(AcmeTableLedger, Readings, Kinds, metadata=metadata)
        registry = scoped_tables(metadata)

        assert set(registry) == {(None, "ledger"), (None, "readings")}
        assert registry[(None, "ledger")].scopes == (
            ScopeColumn(scope="holder", column="holder", on="both", elevable=False),
        )
        assert registry[(None, "ledger")].privileges == frozenset(Privilege)
        assert registry[(None, "readings")].privileges == frozenset({Privilege.SELECT})
        assert registry[(None, "readings")].boundary.column == "region"

    def test_scoped_tables_is_empty_for_a_metadata_without_marked_models(self) -> None:
        metadata = MetaData()

        compile_all(Kinds, metadata=metadata)

        assert scoped_tables(metadata) == {}
