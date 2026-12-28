"""``loom.schema.E001``: a table of a store without row-level security declares its privileges."""

from __future__ import annotations

import pytest

from loom.core.checks import Finding
from loom.core.model import BaseModel, ColumnField, RowScoped, ScopedField
from loom.core.model.types import Integer, String
from loom.core.stores.checks import UNDECLARED_PRIVILEGES_CHECK
from tests.unit.core.persistence.conftest import RunCheck


class Undeclared(BaseModel):
    __tablename__ = "shelves"
    id: int = ColumnField(Integer, primary_key=True)


class AlsoUndeclared(BaseModel):
    __tablename__ = "aisles"
    id: int = ColumnField(Integer, primary_key=True)


class Closed(BaseModel):
    __tablename__ = "ledgers"
    __privileges__ = {}
    id: int = ColumnField(Integer, primary_key=True)


class Inherited(Closed):
    __tablename__ = "volumes"


class Scoped(BaseModel, RowScoped):
    __tablename__ = "notes"
    owner_id: str = ScopedField(String(36), primary_key=True, scope="owner")
    id: int = ColumnField(Integer, primary_key=True)


_SQLALCHEMY = {"backend": "sqlalchemy"}
_UNGUARDED = {"default": _SQLALCHEMY | {"schema": {"roles": {"owner": "o"}}}}


class TestPrivilegesCheck:
    def test_every_undeclared_table_is_reported_sorted(self, run_check: RunCheck) -> None:
        finding = run_check(
            UNDECLARED_PRIVILEGES_CHECK, _UNGUARDED, Undeclared, Closed, AlsoUndeclared
        )

        assert finding == Finding(
            message="stores.default declares no schema.guard and these tables have no "
            "__privileges__: aisles, shelves.",
            hint="declare __privileges__ on the model or its base class, {} for none.",
        )

    @pytest.mark.parametrize(
        ("stores", "model"),
        [
            (_UNGUARDED, Closed),
            (_UNGUARDED, Inherited),
            (_UNGUARDED, Scoped),
            (
                {"default": _SQLALCHEMY | {"schema": {"roles": {"owner": "o"}, "guard": "g"}}},
                Undeclared,
            ),
            ({"default": _SQLALCHEMY | {"schema": {"mode": "external"}}}, Undeclared),
            ({"other": _UNGUARDED["default"]}, Undeclared),
            ({"default": _UNGUARDED["default"] | {"backend": "mongo"}}, Undeclared),
        ],
        ids=[
            "empty",
            "inherited",
            "scoped",
            "guarded",
            "no-roles",
            "another-store",
            "another-backend",
        ],
    )
    def test_nothing_is_reported(
        self, run_check: RunCheck, stores: dict[str, object], model: type[BaseModel]
    ) -> None:
        assert run_check(UNDECLARED_PRIVILEGES_CHECK, stores, model) is None

    def test_a_process_that_scans_no_package_reports_nothing(self, run_check: RunCheck) -> None:
        finding = run_check(UNDECLARED_PRIVILEGES_CHECK, _UNGUARDED, Undeclared, is_scanning=False)

        assert finding is None
