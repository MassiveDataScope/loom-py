from __future__ import annotations

import pytest

from loom.core.errors import InvalidType, InvalidValue
from loom.core.model import BaseModel, ColumnField, ScopedField
from loom.core.model.introspection import (
    PartialIndex,
    declared_checks,
    declared_indexes,
    declared_partial_indexes,
    declared_partial_unique,
    declared_privileges,
    declared_unique,
    scope_columns,
)
from loom.core.model.privilege import Privilege
from loom.core.model.scoped import RowScoped
from loom.core.model.types import Boolean, Integer, Text
from tests.unit.core.doubles import Catalog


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
        assert declared_unique(AcmeDeclaredEntry) == (("holder", "reference"),)
        assert declared_indexes(AcmeDeclaredEntry) == (("holder", "booked_on"),)
        assert declared_unique(Bare) == ()
        assert declared_indexes(Bare) == ()

    def test_a_declared_unique_without_the_boundary_fails_c5(self) -> None:
        class Loose(BaseModel, RowScoped):
            __tablename__ = "loose"
            __unique__ = (("reference",),)
            holder: int = ScopedField(Integer, primary_key=True, scope="holder")
            reference: str = ColumnField(Text)

        with pytest.raises(ValueError, match=r"C5.*Loose.*reference"):
            scope_columns(Loose)

    def test_a_declared_unique_naming_an_unknown_column_is_rejected(self) -> None:
        class Typo(BaseModel, RowScoped):
            __tablename__ = "typo"
            __unique__ = (("holder", "refrence"),)
            holder: int = ScopedField(Integer, primary_key=True, scope="holder")
            reference: str = ColumnField(Text)

        with pytest.raises(ValueError, match=r"Typo.*refrence"):
            declared_unique(Typo)

    def test_global_table_privileges_are_keyed_by_group(self) -> None:
        assert declared_privileges(Catalog) == {"readers": frozenset({Privilege.SELECT})}
        assert declared_privileges(Bare) == {}

    def test_privileges_on_a_scoped_model_are_rejected(self) -> None:
        class ScopedWithGrants(BaseModel, RowScoped):
            __tablename__ = "scoped_with_grants"
            __privileges__ = {"readers": frozenset({Privilege.SELECT})}
            holder: int = ScopedField(Integer, primary_key=True, scope="holder")

        with pytest.raises(ValueError, match=r"ScopedWithGrants.*__privileges__"):
            declared_privileges(ScopedWithGrants)

    def test_an_unknown_group_key_is_rejected(self) -> None:
        class BadGroup(BaseModel):
            __tablename__ = "bad_group"
            __privileges__ = {"admins": frozenset({Privilege.SELECT})}
            id: int = ColumnField(Integer, primary_key=True)

        with pytest.raises(ValueError, match=r"BadGroup.*admins"):
            declared_privileges(BadGroup)

    def test_a_privilege_outside_the_closed_set_is_rejected(self) -> None:
        class Truncating(BaseModel):
            __tablename__ = "truncating"
            __privileges__ = {"writers": frozenset({"TRUNCATE"})}
            id: int = ColumnField(Integer, primary_key=True)

        with pytest.raises(ValueError, match=r"Truncating.*TRUNCATE"):
            declared_privileges(Truncating)


class AcmeDeclaredSeat(BaseModel, RowScoped):
    __tablename__ = "seats"
    __checks__ = {"status_code": "status_code IN ('active', 'removed')"}
    __partial_unique__ = {"owner": (("holder",), "is_owner")}
    __partial_indexes__ = {"guest": (("holder",), "NOT is_owner")}
    holder: int = ScopedField(Integer, primary_key=True, scope="holder")
    id: int = ColumnField(Integer, primary_key=True, autoincrement=True)
    status_code: str = ColumnField(Text)
    is_owner: bool = ColumnField(Boolean)


PARTIAL_READERS = {
    "__partial_unique__": declared_partial_unique,
    "__partial_indexes__": declared_partial_indexes,
}
each_partial_attribute = pytest.mark.parametrize("attribute", list(PARTIAL_READERS))


def _partial(attribute: str, declared: object) -> type:
    namespace: dict[str, object] = {
        "__tablename__": "partial",
        attribute: declared,
        "__annotations__": {"id": int, "is_owner": bool},
        "id": ColumnField(Integer, primary_key=True),
        "is_owner": ColumnField(Boolean),
    }
    return type("Partial", (BaseModel,), namespace)


class TestDeclaredChecks:
    def test_named_checks_are_read_from_the_model(self) -> None:
        assert declared_checks(AcmeDeclaredSeat) == {
            "status_code": "status_code IN ('active', 'removed')"
        }
        assert declared_checks(Bare) == {}

    @pytest.mark.parametrize("rule", ["Status", "1st", "check", "pg_rule", "a-b", ""])
    def test_a_check_rule_that_is_not_an_identifier_is_rejected(self, rule: str) -> None:
        class Odd(BaseModel):
            __tablename__ = "odd"
            __checks__ = {rule: "id > 0"}
            id: int = ColumnField(Integer, primary_key=True)

        with pytest.raises(ValueError, match=r"Odd: __checks__ rule"):
            declared_checks(Odd)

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

        with pytest.raises(error, match=r"Blank: __checks__ rule 'positive'"):
            declared_checks(Blank)

    @pytest.mark.parametrize("declared", [[("positive", "id > 0")], "id > 0", ("id > 0",)])
    def test_checks_that_are_not_a_mapping_are_rejected(self, declared: object) -> None:
        class Listed(BaseModel):
            __tablename__ = "listed"
            __checks__ = declared
            id: int = ColumnField(Integer, primary_key=True)

        with pytest.raises(InvalidType, match=r"Listed: __checks__ must be a mapping"):
            declared_checks(Listed)

    def test_a_check_rule_that_is_not_a_string_is_rejected(self) -> None:
        class Numbered(BaseModel):
            __tablename__ = "numbered"
            __checks__ = {1: "id > 0"}
            id: int = ColumnField(Integer, primary_key=True)

        with pytest.raises(InvalidType, match=r"Numbered: __checks__ rule 1 must be a string"):
            declared_checks(Numbered)

    @each_partial_attribute
    def test_partial_indexes_that_are_not_a_mapping_are_rejected(self, attribute: str) -> None:
        model = _partial(attribute, [("owner", (("id",), "is_owner"))])

        with pytest.raises(InvalidType, match=rf"Partial: {attribute} must be a mapping"):
            PARTIAL_READERS[attribute](model)

    def test_partial_indexes_are_read_from_the_model(self) -> None:
        declared = (
            declared_partial_unique(AcmeDeclaredSeat),
            declared_partial_indexes(AcmeDeclaredSeat),
        )

        assert declared == (
            (PartialIndex(rule="owner", columns=("holder",), where="is_owner", unique=True),),
            (PartialIndex(rule="guest", columns=("holder",), where="NOT is_owner", unique=False),),
        )

    @each_partial_attribute
    def test_a_model_without_partial_indexes_declares_none(self, attribute: str) -> None:
        assert PARTIAL_READERS[attribute](Bare) == ()

    @each_partial_attribute
    def test_a_partial_index_naming_an_unknown_column_is_rejected(self, attribute: str) -> None:
        model = _partial(attribute, {"owner": (("id", "is_ownr"), "is_owner")})

        with pytest.raises(ValueError, match=rf"Partial: {attribute} rule 'owner'.*'is_ownr'"):
            PARTIAL_READERS[attribute](model)

    @each_partial_attribute
    @pytest.mark.parametrize(
        ("entry", "error"),
        [
            (((), "is_owner"), InvalidValue),
            ((("id",), ""), InvalidValue),
            ((("id",), None), InvalidType),
            (("id", "is_owner"), InvalidType),
            ((("id",),), InvalidValue),
        ],
        ids=["no-columns", "empty-predicate", "predicate-not-str", "columns-not-tuple", "single"],
    )
    def test_a_malformed_partial_index_is_rejected(
        self, attribute: str, entry: object, error: type[Exception]
    ) -> None:
        model = _partial(attribute, {"owner": entry})

        with pytest.raises(error, match=rf"Partial: {attribute} rule 'owner'"):
            PARTIAL_READERS[attribute](model)

    @each_partial_attribute
    def test_a_partial_index_rule_that_is_not_an_identifier_is_rejected(
        self, attribute: str
    ) -> None:
        model = _partial(attribute, {"Owner": (("id",), "is_owner")})

        with pytest.raises(ValueError, match=rf"Partial: {attribute} rule 'Owner'"):
            PARTIAL_READERS[attribute](model)

    def test_a_partial_unique_without_the_boundary_fails_c5(self) -> None:
        class LooseOwner(BaseModel, RowScoped):
            __tablename__ = "loose_owner"
            __partial_unique__ = {"owner": (("roster",), "is_owner")}
            holder: int = ScopedField(Integer, primary_key=True, scope="holder")
            roster: int = ColumnField(Integer)
            is_owner: bool = ColumnField(Boolean)

        with pytest.raises(
            ValueError, match=r"C5: LooseOwner partial unique owner \(roster\) lacks the boundary"
        ):
            scope_columns(LooseOwner)

    def test_a_partial_unique_with_the_boundary_passes_c5(self) -> None:
        assert [scope.column for scope in scope_columns(AcmeDeclaredSeat)] == ["holder"]
