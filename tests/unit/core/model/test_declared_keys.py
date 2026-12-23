from __future__ import annotations

from collections.abc import Callable

import pytest

from loom.core.errors import InvalidType, InvalidValue
from loom.core.model import BaseModel, ColumnField, ScopedField
from loom.core.model.introspection import (
    ModelConstraints,
    ModelDeclaration,
    PartialIndex,
    PartialKind,
    RowScope,
)
from loom.core.model.privilege import Privilege
from loom.core.model.scoped import RowScoped
from loom.core.model.types import Boolean, Integer, Text
from loom.testing import make
from tests.unit.core.doubles import Catalog, partial_index_model


class AcmeDeclaredEntry(BaseModel, RowScoped):
    __tablename__ = "entries"
    __unique__ = (("holder", "reference"),)
    __indexes__ = (("holder", "booked_on"),)
    holder: int = ScopedField(Integer, primary_key=True, scope="holder")
    id: int = ColumnField(Integer, primary_key=True, autoincrement=True)
    reference: str = ColumnField(Text)
    booked_on: str = ColumnField(Text)


class Bare(BaseModel):
    __tablename__ = "bare"
    id: int = ColumnField(Integer, primary_key=True)


class TestDeclaredKeys:
    def test_composite_unique_and_indexes_are_read_from_the_model(self) -> None:
        assert make(ModelConstraints, model=AcmeDeclaredEntry).unique() == (
            ("holder", "reference"),
        )
        assert make(ModelConstraints, model=AcmeDeclaredEntry).indexes() == (
            ("holder", "booked_on"),
        )
        assert make(ModelConstraints, model=Bare).unique() == ()
        assert make(ModelConstraints, model=Bare).indexes() == ()

    def test_a_declared_unique_without_the_boundary_fails_c5(self) -> None:
        class Loose(BaseModel, RowScoped):
            __tablename__ = "loose"
            __unique__ = (("reference",),)
            holder: int = ScopedField(Integer, primary_key=True, scope="holder")
            reference: str = ColumnField(Text)

        row_scope = make(RowScope, model=Loose)
        with pytest.raises(ValueError, match=r"C5.*Loose.*reference"):
            row_scope.columns()

    def test_a_declared_unique_naming_an_unknown_column_is_rejected(self) -> None:
        class Typo(BaseModel, RowScoped):
            __tablename__ = "typo"
            __unique__ = (("holder", "refrence"),)
            holder: int = ScopedField(Integer, primary_key=True, scope="holder")
            reference: str = ColumnField(Text)

        constraints = make(ModelConstraints, model=Typo)
        with pytest.raises(ValueError, match=r"Typo.*refrence"):
            constraints.unique()

    def test_global_table_privileges_are_keyed_by_group(self) -> None:
        assert make(ModelDeclaration, model=Catalog).privileges == {
            "readers": frozenset({Privilege.SELECT})
        }
        assert make(ModelDeclaration, model=Bare).privileges == {}

    def test_privileges_on_a_scoped_model_are_rejected(self) -> None:
        class ScopedWithGrants(BaseModel, RowScoped):
            __tablename__ = "scoped_with_grants"
            __privileges__ = {"readers": frozenset({Privilege.SELECT})}
            holder: int = ScopedField(Integer, primary_key=True, scope="holder")

        with pytest.raises(ValueError, match=r"ScopedWithGrants.*__privileges__"):
            _ = make(ModelDeclaration, model=ScopedWithGrants).privileges

    def test_an_unknown_group_key_is_rejected(self) -> None:
        class BadGroup(BaseModel):
            __tablename__ = "bad_group"
            __privileges__ = {"admins": frozenset({Privilege.SELECT})}
            id: int = ColumnField(Integer, primary_key=True)

        with pytest.raises(ValueError, match=r"BadGroup.*admins"):
            _ = make(ModelDeclaration, model=BadGroup).privileges

    def test_a_privilege_outside_the_closed_set_is_rejected(self) -> None:
        class Truncating(BaseModel):
            __tablename__ = "truncating"
            __privileges__ = {"writers": frozenset({"TRUNCATE"})}
            id: int = ColumnField(Integer, primary_key=True)

        with pytest.raises(ValueError, match=r"Truncating.*TRUNCATE"):
            _ = make(ModelDeclaration, model=Truncating).privileges


class AcmeDeclaredSeat(BaseModel, RowScoped):
    __tablename__ = "seats"
    __checks__ = {"status_code": "status_code IN ('active', 'removed')"}
    __partial_unique__ = {"owner": (("holder",), "is_owner")}
    holder: int = ScopedField(Integer, primary_key=True, scope="holder")
    id: int = ColumnField(Integer, primary_key=True, autoincrement=True)
    status_code: str = ColumnField(Text)
    is_owner: bool = ColumnField(Boolean)


PartialReader = Callable[[ModelConstraints], tuple[PartialIndex, ...]]
each_partial_kind = pytest.mark.parametrize(
    ("kind", "reader"),
    [
        (PartialKind.UNIQUE, ModelConstraints.partial_unique),
        (PartialKind.NON_UNIQUE, ModelConstraints.partial_indexes),
    ],
    ids=["partial-unique", "partial-indexes"],
)


class TestDeclaredChecks:
    def test_named_checks_are_read_from_the_model(self) -> None:
        assert make(ModelConstraints, model=AcmeDeclaredSeat).checks() == {
            "status_code": "status_code IN ('active', 'removed')"
        }
        assert make(ModelConstraints, model=Bare).checks() == {}

    @pytest.mark.parametrize("rule", ["Status", "1st", "check", "pg_rule", "a-b", ""])
    def test_a_check_rule_that_is_not_an_identifier_is_rejected(self, rule: str) -> None:
        class Odd(BaseModel):
            __tablename__ = "odd"
            __checks__ = {rule: "id > 0"}
            id: int = ColumnField(Integer, primary_key=True)

        constraints = make(ModelConstraints, model=Odd)
        with pytest.raises(ValueError, match=r"Odd: __checks__ rule"):
            constraints.checks()

    @pytest.mark.parametrize(
        ("expression", "error"), [("", InvalidValue), ("   ", InvalidValue), (42, InvalidType)]
    )
    def test_a_check_without_an_sql_expression_is_rejected(
        self, expression: object, error: type[Exception]
    ) -> None:
        class Blank(BaseModel):
            __tablename__ = "blank"
            __checks__ = {"positive": expression}
            id: int = ColumnField(Integer, primary_key=True)

        constraints = make(ModelConstraints, model=Blank)
        with pytest.raises(error, match=r"Blank: __checks__ rule 'positive'"):
            constraints.checks()

    @pytest.mark.parametrize("declared", [[("positive", "id > 0")], "id > 0", ("id > 0",)])
    def test_checks_that_are_not_a_mapping_are_rejected(self, declared: object) -> None:
        class Listed(BaseModel):
            __tablename__ = "listed"
            __checks__ = declared
            id: int = ColumnField(Integer, primary_key=True)

        constraints = make(ModelConstraints, model=Listed)
        with pytest.raises(InvalidType, match=r"Listed: __checks__ must be a mapping"):
            constraints.checks()

    def test_a_check_rule_that_is_not_a_string_is_rejected(self) -> None:
        class Numbered(BaseModel):
            __tablename__ = "numbered"
            __checks__ = {1: "id > 0"}
            id: int = ColumnField(Integer, primary_key=True)

        constraints = make(ModelConstraints, model=Numbered)
        with pytest.raises(InvalidType, match=r"Numbered: __checks__ rule 1 must be a string"):
            constraints.checks()


class TestDeclaredPartialIndexes:
    @each_partial_kind
    def test_partial_indexes_are_read_from_the_model(
        self, kind: PartialKind, reader: PartialReader
    ) -> None:
        model = partial_index_model(kind, {"owner": (("id",), "is_owner")})

        assert reader(make(ModelConstraints, model=model)) == (
            PartialIndex("owner", ("id",), "is_owner", kind),
        )

    @each_partial_kind
    def test_a_model_without_partial_rules_declares_none(
        self, kind: PartialKind, reader: PartialReader
    ) -> None:
        assert reader(make(ModelConstraints, model=Bare)) == ()

    @each_partial_kind
    @pytest.mark.parametrize(
        ("declared", "error", "detail"),
        [
            ([("owner", (("id",), "is_owner"))], InvalidType, "must be a mapping"),
            ({"owner": (("id", "is_ownr"), "is_owner")}, InvalidValue, "rule 'owner'.*'is_ownr'"),
            ({"Owner": (("id",), "is_owner")}, InvalidValue, "rule 'Owner'"),
            ({"owner": ((), "is_owner")}, InvalidValue, "rule 'owner'"),
            ({"owner": (("id",), "")}, InvalidValue, "rule 'owner'"),
            ({"owner": (("id",), None)}, InvalidType, "rule 'owner'"),
            ({"owner": ("id", "is_owner")}, InvalidType, "rule 'owner'"),
            ({"owner": (("id",),)}, InvalidValue, "rule 'owner'"),
        ],
        ids=[
            "not-a-mapping",
            "unknown-column",
            "rule-not-identifier",
            "no-columns",
            "empty-predicate",
            "predicate-not-str",
            "columns-not-tuple",
            "single",
        ],
    )
    def test_a_malformed_partial_declaration_is_rejected(
        self,
        kind: PartialKind,
        reader: PartialReader,
        declared: object,
        error: type[Exception],
        detail: str,
    ) -> None:
        model = partial_index_model(kind, declared)

        with pytest.raises(error, match=rf"Partial: {kind} {detail}"):
            reader(make(ModelConstraints, model=model))

    def test_a_partial_unique_without_the_boundary_fails_c5(self) -> None:
        class LooseOwner(BaseModel, RowScoped):
            __tablename__ = "loose_owner"
            __partial_unique__ = {"owner": (("roster",), "is_owner")}
            holder: int = ScopedField(Integer, primary_key=True, scope="holder")
            roster: int = ColumnField(Integer)
            is_owner: bool = ColumnField(Boolean)

        row_scope = make(RowScope, model=LooseOwner)
        with pytest.raises(
            ValueError, match=r"C5: LooseOwner partial unique owner \(roster\) lacks the boundary"
        ):
            row_scope.columns()

    def test_a_partial_unique_with_the_boundary_passes_c5(self) -> None:
        assert [scope.column for scope in make(RowScope, model=AcmeDeclaredSeat).columns()] == [
            "holder"
        ]
