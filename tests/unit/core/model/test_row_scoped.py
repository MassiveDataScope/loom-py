from __future__ import annotations

from typing import Annotated

import pytest

from loom.core.model import BaseModel, ColumnFieldSpec, Field
from loom.core.model.introspection import ModelDeclaration, RowScope
from loom.core.model.privilege import READ_WRITE, Privilege
from loom.core.model.scoped import RowScoped, ScopeColumn
from loom.core.model.types import Integer, String, Text
from loom.testing import make
from tests.unit.core.doubles import Plain


class Scoped(BaseModel, RowScoped):
    __tablename__ = "scoped"
    key: str = ColumnFieldSpec.scoped(String(36), primary_key=True, scope="holder")
    id: int = ColumnFieldSpec.column(Integer, primary_key=True, autoincrement=True)
    editor: str = ColumnFieldSpec.scoped(Text, scope="editor", on="write", elevable=True)
    body: str = ColumnFieldSpec.column(Text)


class TestRowScopePrivileges:
    def test_the_privilege_set_is_closed_to_the_four_row_operations(self) -> None:
        assert {p.value for p in Privilege} == {"SELECT", "INSERT", "UPDATE", "DELETE"}
        assert frozenset(Privilege) == READ_WRITE

    def test_the_marker_adds_no_column_and_grants_read_write_by_default(self) -> None:
        assert [c.column for c in make(RowScope, model=Scoped).columns()] == ["key", "editor"]
        assert Scoped.__scope_privileges__ == READ_WRITE
        assert make(ModelDeclaration, model=Scoped).is_row_scoped() is True
        assert make(ModelDeclaration, model=Plain).is_row_scoped() is False

    def test_scope_columns_describe_each_scope_and_its_reach(self) -> None:
        holder, editor = make(RowScope, model=Scoped).columns()

        assert holder == ScopeColumn(scope="holder", column="key", on="both", elevable=False)
        assert holder.is_boundary is True
        assert editor == ScopeColumn(scope="editor", column="editor", on="write", elevable=True)
        assert editor.is_boundary is False

    def test_an_unmarked_model_has_no_scope_columns(self) -> None:
        assert make(RowScope, model=Plain).columns() == ()

    def test_c1_a_marked_table_without_a_boundary_scope_is_rejected(self) -> None:
        class NoBoundary(BaseModel, RowScoped):
            __tablename__ = "no_boundary"
            id: int = ColumnFieldSpec.column(Integer, primary_key=True)
            editor: str = ColumnFieldSpec.scoped(Text, scope="editor", on="write", elevable=True)

        with pytest.raises(ValueError, match=r"C1.*NoBoundary"):
            make(RowScope, model=NoBoundary).columns()

    def test_c1_two_boundary_scopes_are_rejected(self) -> None:
        class TwoBoundaries(BaseModel, RowScoped):
            __tablename__ = "two_boundaries"
            a: int = ColumnFieldSpec.scoped(Integer, primary_key=True, scope="a")
            b: int = ColumnFieldSpec.scoped(Integer, primary_key=True, scope="b")

        with pytest.raises(ValueError, match=r"C1.*TwoBoundaries"):
            make(RowScope, model=TwoBoundaries).columns()

    def test_c2_elevable_is_only_allowed_on_write_scopes(self) -> None:
        class ReadElevable(BaseModel, RowScoped):
            __tablename__ = "read_elevable"
            key: int = ColumnFieldSpec.scoped(Integer, primary_key=True, scope="holder")
            viewer: str = ColumnFieldSpec.scoped(Text, scope="viewer", on="read", elevable=True)

        with pytest.raises(ValueError, match=r"C2.*ReadElevable.*viewer"):
            make(RowScope, model=ReadElevable).columns()

    @pytest.mark.parametrize("name", ["Holder", "my-scope", "1st", ""])
    def test_c3_scope_names_must_be_identifiers(self, name: str) -> None:
        class BadName(BaseModel, RowScoped):
            __tablename__ = "bad_name"
            key: int = ColumnFieldSpec.scoped(Integer, primary_key=True, scope=name)

        with pytest.raises(ValueError, match=r"C3.*BadName.*key"):
            make(RowScope, model=BadName).columns()

    def test_c3_a_scope_name_cannot_repeat_within_a_table(self) -> None:
        class Repeated(BaseModel, RowScoped):
            __tablename__ = "repeated"
            key: int = ColumnFieldSpec.scoped(Integer, primary_key=True, scope="holder")
            other: int = ColumnFieldSpec.scoped(Integer, scope="holder", on="write")

        with pytest.raises(ValueError, match=r"C3.*Repeated.*other"):
            make(RowScope, model=Repeated).columns()

    def test_c4_scope_options_on_an_unmarked_model_are_rejected(self) -> None:
        class Unmarked(BaseModel):
            __tablename__ = "unmarked"
            key: int = ColumnFieldSpec.scoped(Integer, primary_key=True, scope="holder")

        with pytest.raises(ValueError, match=r"C4.*Unmarked.*key"):
            make(RowScope, model=Unmarked).columns()


WRITE_ONLY = Field(on="write")
ELEVABLE = Field(elevable=True)


class TestRowScopeReach:
    def test_c4_a_reach_without_a_scope_is_rejected(self) -> None:
        class WriteOnly(BaseModel, RowScoped):
            __tablename__ = "write_only"
            key: int = ColumnFieldSpec.scoped(Integer, primary_key=True, scope="holder")
            loose: Annotated[str, Text, WRITE_ONLY]

        with pytest.raises(ValueError, match=r"C4.*WriteOnly.*loose"):
            make(RowScope, model=WriteOnly).columns()

    def test_c4_elevable_without_a_scope_is_rejected(self) -> None:
        class Elevable(BaseModel, RowScoped):
            __tablename__ = "elevable"
            key: int = ColumnFieldSpec.scoped(Integer, primary_key=True, scope="holder")
            loose: Annotated[str, Text, ELEVABLE]

        with pytest.raises(ValueError, match=r"C4.*Elevable.*loose"):
            make(RowScope, model=Elevable).columns()

    def test_c5_the_primary_key_must_contain_the_boundary_column(self) -> None:
        class PkWithoutBoundary(BaseModel, RowScoped):
            __tablename__ = "pk_without_boundary"
            id: int = ColumnFieldSpec.column(Integer, primary_key=True)
            key: int = ColumnFieldSpec.scoped(Integer, scope="holder")

        with pytest.raises(ValueError, match=r"C5.*PkWithoutBoundary.*id"):
            make(RowScope, model=PkWithoutBoundary).columns()

    def test_c5_a_single_column_unique_without_the_boundary_is_rejected(self) -> None:
        class UniqueWithoutBoundary(BaseModel, RowScoped):
            __tablename__ = "unique_without_boundary"
            key: int = ColumnFieldSpec.scoped(Integer, primary_key=True, scope="holder")
            reference: str = ColumnFieldSpec.column(Text, unique=True)

        with pytest.raises(ValueError, match=r"C5.*UniqueWithoutBoundary.*reference"):
            make(RowScope, model=UniqueWithoutBoundary).columns()

    def test_c8_the_boundary_column_cannot_be_nullable(self) -> None:
        class NullableBoundary(BaseModel, RowScoped):
            __tablename__ = "nullable_boundary"
            key: int | None = ColumnFieldSpec.scoped(
                Integer, primary_key=True, nullable=True, scope="holder"
            )

        with pytest.raises(ValueError, match=r"C8.*NullableBoundary.*key"):
            make(RowScope, model=NullableBoundary).columns()

    def test_c8_an_optional_boundary_in_the_primary_key_is_not_null_and_accepted(self) -> None:
        class OptionalBoundary(BaseModel, RowScoped):
            __tablename__ = "optional_boundary"
            key: int | None = ColumnFieldSpec.scoped(Integer, primary_key=True, scope="holder")

        assert [c.column for c in make(RowScope, model=OptionalBoundary).columns()] == ["key"]
        assert (
            make(ModelDeclaration, model=OptionalBoundary).column_fields()["key"].field.nullable
            is False
        )

    def test_other_scope_columns_may_be_nullable(self) -> None:
        class NullableEditor(BaseModel, RowScoped):
            __tablename__ = "nullable_editor"
            key: int = ColumnFieldSpec.scoped(Integer, primary_key=True, scope="holder")
            editor: str | None = ColumnFieldSpec.scoped(
                Text, nullable=True, scope="editor", on="write"
            )

        assert [c.column for c in make(RowScope, model=NullableEditor).columns()] == [
            "key",
            "editor",
        ]
