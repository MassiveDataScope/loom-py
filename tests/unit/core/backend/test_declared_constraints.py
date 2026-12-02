from __future__ import annotations

from typing import Any

import pytest
from sqlalchemy import CheckConstraint, Index, MetaData, UniqueConstraint
from sqlalchemy.dialects import postgresql
from sqlalchemy.schema import AddConstraint, CreateIndex

from loom.core.config import ConfigError
from loom.core.model import BaseModel, ColumnFieldSpec, OnDelete, PartialKind, RowScoped
from loom.core.model.types import Boolean, Integer, String, Text
from loom.stores.sqlalchemy.schema import compile_all, configured_naming_convention
from tests.unit.core.doubles import partial_index_model

CONVENTION = {
    "pk": "pk_%(table_name)s",
    "fk": "fk_%(table_name)s_%(column_0_N_name)s",
    "uq": "uq_%(table_name)s_%(column_0_N_name)s",
    "ck": "ck_%(table_name)s_%(constraint_name)s",
    "ix": "ix_%(table_name)s_%(column_0_N_name)s",
}


class Roster(BaseModel, RowScoped):
    __tablename__ = "rosters"
    __unique__ = (("tenant_id", "code"),)
    tenant_id: str = ColumnFieldSpec.scoped(String(36), primary_key=True, scope="tenant")
    id: int = ColumnFieldSpec.column(Integer, primary_key=True, autoincrement=True)
    code: str = ColumnFieldSpec.column(Text)


class AcmeConstraintSeat(BaseModel, RowScoped):
    __tablename__ = "seats"
    __checks__ = {"status_code": "status_code IN ('active', 'removed')"}
    __partial_unique__ = {"owner": (("tenant_id", "roster_id"), "is_owner")}
    __partial_indexes__ = {"active": (("tenant_id", "roster_id"), "status_code = 'active'")}
    __indexes__ = (("tenant_id", "status_code"),)
    tenant_id: str = ColumnFieldSpec.scoped(String(36), primary_key=True, scope="tenant")
    id: int = ColumnFieldSpec.column(Integer, primary_key=True, autoincrement=True)
    roster_id: int = ColumnFieldSpec.column(
        Integer, foreign_key="rosters.id", on_delete=OnDelete.CASCADE
    )
    status_code: str = ColumnFieldSpec.column(Text)
    is_owner: bool = ColumnFieldSpec.column(Boolean)


def _compiled(convention: dict[str, str] | None = None) -> MetaData:
    metadata = MetaData(naming_convention=convention)
    compile_all(Roster, AcmeConstraintSeat, metadata=metadata)
    return metadata


def _checks(metadata: MetaData, table: str) -> list[CheckConstraint]:
    return [c for c in metadata.tables[table].constraints if isinstance(c, CheckConstraint)]


def _index(metadata: MetaData, table: str, name: str) -> Index:
    return next(index for index in metadata.tables[table].indexes if index.name == name)


def _ddl(element: Any) -> str:
    return str(element.compile(dialect=postgresql.dialect()))


class TestDeclaredConstraints:
    def test_a_declared_check_compiles_to_a_named_check_constraint(self) -> None:
        metadata = _compiled()

        (check,) = _checks(metadata, "seats")

        assert check.name == "status_code"
        assert str(check.sqltext) == "status_code IN ('active', 'removed')"
        assert _ddl(AddConstraint(check)).endswith(
            "CONSTRAINT status_code CHECK (status_code IN ('active', 'removed'))"
        )

    @pytest.mark.parametrize(
        ("name", "ddl"),
        [
            (
                "uq_seats_owner",
                "CREATE UNIQUE INDEX uq_seats_owner ON seats (tenant_id, roster_id) WHERE is_owner",
            ),
            (
                "ix_seats_active",
                "CREATE INDEX ix_seats_active ON seats (tenant_id, roster_id) "
                "WHERE status_code = 'active'",
            ),
        ],
        ids=["partial-unique", "partial-indexes"],
    )
    def test_a_partial_index_compiles_to_a_named_index_with_its_predicate(
        self, name: str, ddl: str
    ) -> None:
        index = _index(_compiled(), "seats", name)

        assert _ddl(CreateIndex(index)) == ddl

    def test_a_scoped_partial_unique_without_the_boundary_fails_at_compile_time(self) -> None:
        class LooseSeat(BaseModel, RowScoped):
            __tablename__ = "loose_seats"
            __partial_unique__ = {"owner": (("roster_id",), "is_owner")}
            tenant_id: str = ColumnFieldSpec.scoped(String(36), primary_key=True, scope="tenant")
            id: int = ColumnFieldSpec.column(Integer, primary_key=True, autoincrement=True)
            roster_id: int = ColumnFieldSpec.column(Integer)
            is_owner: bool = ColumnFieldSpec.column(Boolean)

        metadata = MetaData()
        with pytest.raises(ValueError, match=r"C5: LooseSeat partial unique owner"):
            compile_all(LooseSeat, metadata=metadata)

    def test_a_scoped_partial_index_without_the_boundary_compiles(self) -> None:
        class OpenSeat(BaseModel, RowScoped):
            __tablename__ = "open_seats"
            __partial_indexes__ = {"open": (("roster_id",), "roster_id > 0")}
            tenant_id: str = ColumnFieldSpec.scoped(String(36), primary_key=True, scope="tenant")
            roster_id: int = ColumnFieldSpec.column(Integer)

        metadata = MetaData()

        compile_all(OpenSeat, metadata=metadata)

        assert _index(metadata, "open_seats", "ix_open_seats_open").columns.keys() == ["roster_id"]

    def test_without_a_naming_convention_names_are_unchanged(self) -> None:
        metadata = _compiled()
        seats = metadata.tables["seats"]
        rosters = metadata.tables["rosters"]

        (unique,) = [c for c in rosters.constraints if isinstance(c, UniqueConstraint)]
        (foreign_key,) = seats.foreign_key_constraints
        assert unique.name is None
        assert foreign_key.name is None
        assert seats.primary_key.name is None
        assert {index.name for index in seats.indexes} == {
            "uq_seats_owner",
            "ix_seats_active",
            "ix_seats_tenant_id_status_code",
        }

    def test_a_naming_convention_names_keys_foreign_keys_and_checks(self) -> None:
        metadata = _compiled(CONVENTION)
        seats = metadata.tables["seats"]
        rosters = metadata.tables["rosters"]

        (unique,) = [c for c in rosters.constraints if isinstance(c, UniqueConstraint)]
        (foreign_key,) = seats.foreign_key_constraints
        (check,) = _checks(metadata, "seats")
        assert unique.name == "uq_rosters_tenant_id_code"
        assert foreign_key.name == "fk_seats_tenant_id_roster_id"
        assert check.name == "ck_seats_status_code"
        assert seats.primary_key.name == "pk_seats"
        assert rosters.primary_key.name == "pk_rosters"

    def test_a_configured_naming_convention_is_validated_and_copied(self) -> None:
        assert configured_naming_convention(None, path="stores.default") is None
        assert configured_naming_convention(CONVENTION, path="stores.default") == CONVENTION

    def test_a_configured_naming_convention_with_an_unknown_kind_names_the_setting(self) -> None:
        with pytest.raises(
            ConfigError,
            match=r"^stores\.default\.schema\.naming_convention: unknown kind;",
        ):
            configured_naming_convention({"primary": "pk_%(table_name)s"}, path="stores.default")

    def test_a_naming_convention_does_not_rename_explicitly_named_indexes(self) -> None:
        by_constraint_name = {**CONVENTION, "ix": "ix_%(table_name)s_%(constraint_name)s"}

        for convention in (CONVENTION, by_constraint_name):
            seats = _compiled(convention).tables["seats"]
            assert {index.name for index in seats.indexes} == {
                "uq_seats_owner",
                "ix_seats_active",
                "ix_seats_tenant_id_status_code",
            }

    def test_a_check_name_longer_than_postgres_allows_fails_at_compile_time(self) -> None:
        rule = "r" * 60

        class Verbose(BaseModel):
            __tablename__ = "verbose"
            __checks__ = {rule: "id > 0"}
            id: int = ColumnFieldSpec.column(Integer, primary_key=True)

        compile_all(Verbose, metadata=MetaData())
        metadata = MetaData(naming_convention=CONVENTION)
        with pytest.raises(ValueError, match=rf"Verbose: __checks__ rule '{rule}'.*63 bytes"):
            compile_all(Verbose, metadata=metadata)

    @pytest.mark.parametrize("kind", list(PartialKind), ids=["partial-unique", "partial-indexes"])
    def test_a_partial_index_name_longer_than_postgres_allows_fails_at_compile_time(
        self, kind: PartialKind
    ) -> None:
        rule = "r" * 55
        model = partial_index_model(kind, {rule: (("id",), "is_owner")})

        with pytest.raises(ValueError, match=rf"Partial: {kind} rule '{rule}'.*63 bytes"):
            compile_all(model, metadata=MetaData())

    def test_an_index_name_longer_than_postgres_allows_fails_at_compile_time(self) -> None:
        class Indexed(BaseModel):
            __tablename__ = "t" * 50
            __indexes__ = (("long_column",),)
            id: int = ColumnFieldSpec.column(Integer, primary_key=True)
            long_column: int = ColumnFieldSpec.column(Integer)

        metadata = MetaData()
        with pytest.raises(ValueError, match=r"Indexed: __indexes__ \(long_column\).*63 bytes"):
            compile_all(Indexed, metadata=metadata)


class Shift(BaseModel, RowScoped):
    __tablename__ = "shifts"
    tenant_id: str = ColumnFieldSpec.scoped(String(36), primary_key=True, scope="tenant")
    id: int = ColumnFieldSpec.column(Integer, primary_key=True, autoincrement=True)
    roster_id: int = ColumnFieldSpec.column(
        Integer, foreign_key="rosters.id", on_delete=OnDelete.CASCADE
    )
    cover_id: int = ColumnFieldSpec.column(
        Integer, foreign_key="rosters.id", on_delete=OnDelete.CASCADE
    )


class TestConstraintNameCollisions:
    def test_two_constraints_of_one_table_resolving_to_one_name_fail_at_compile_time(self) -> None:
        by_first_column = {**CONVENTION, "fk": "fk_%(table_name)s_%(column_0_name)s"}
        metadata = MetaData(naming_convention=by_first_column)

        with pytest.raises(
            ValueError,
            match=r"Shift: table shifts has two constraints or indexes named "
            r"'fk_shifts_tenant_id'; name them apart, for FKs with fk_",
        ):
            compile_all(Roster, Shift, metadata=metadata)

    def test_the_recommended_fk_convention_names_every_composite_fk_apart(self) -> None:
        metadata = MetaData(naming_convention=CONVENTION)

        compile_all(Roster, Shift, metadata=metadata)

        assert {fk.name for fk in metadata.tables["shifts"].foreign_key_constraints} == {
            "fk_shifts_tenant_id_roster_id",
            "fk_shifts_tenant_id_cover_id",
        }

    def test_a_constraint_and_an_index_sharing_a_name_fail_at_compile_time(self) -> None:
        class Clash(BaseModel):
            __tablename__ = "clash"
            __checks__ = {"uq_clash_rule": "id > 0"}
            __partial_unique__ = {"rule": (("id",), "id > 0")}
            id: int = ColumnFieldSpec.column(Integer, primary_key=True)

        metadata = MetaData()
        with pytest.raises(ValueError, match=r"Clash: table clash has two constraints or indexes"):
            compile_all(Clash, metadata=metadata)

    def test_a_partial_index_sharing_an_index_name_names_both_declarations(self) -> None:
        rule = {"is_owner": (("id",), "is_owner")}
        model = partial_index_model(PartialKind.NON_UNIQUE, rule, __indexes__=(("is_owner",),))

        with pytest.raises(
            ValueError,
            match=r"'ix_partial_is_owner', from __indexes__ \(is_owner\) and "
            r"__partial_indexes__ rule 'is_owner'; name them apart$",
        ):
            compile_all(model, metadata=MetaData())
