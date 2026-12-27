"""``loom.schema.E002``: each table of a store with migration groups is in exactly one."""

from __future__ import annotations

import pytest

from loom.core.checks import Finding
from loom.core.model import BaseModel, ColumnField
from loom.core.model.types import Integer
from loom.core.stores.checks import UNGROUPED_TABLES_CHECK
from tests.unit.core.persistence.conftest import RunCheck


class Shelf(BaseModel):
    __tablename__ = "shelves"
    id: int = ColumnField(Integer, primary_key=True)


class TestUngroupedTablesCheck:
    @staticmethod
    def _stores(groups: list[list[str]] | None) -> dict[str, object]:
        schema = {} if groups is None else {"migrations": [{"models": held} for held in groups]}
        return {"default": {"backend": "sqlalchemy", "schema": schema}}

    @pytest.mark.parametrize(
        "groups",
        [[["elsewhere"]], [["tests.unit.core.persist"]], [["tests"], ["tests.unit"]]],
        ids=["no-group", "not-a-whole-package", "two-groups"],
    )
    def test_a_table_outside_exactly_one_group_is_reported(
        self, run_check: RunCheck, groups: list[list[str]]
    ) -> None:
        finding = run_check(UNGROUPED_TABLES_CHECK, self._stores(groups), Shelf)

        assert finding == Finding(
            message="stores.default.schema.migrations holds these tables in no group or in "
            "two: shelves.",
            hint="write in each group's models the packages of its models, each table in one.",
        )

    @pytest.mark.parametrize(
        "groups",
        [[["tests.unit"], ["elsewhere"]], [[__name__]], None],
        ids=["held-by-a-parent-package", "held-by-its-module", "no-migrations"],
    )
    def test_nothing_is_reported(self, run_check: RunCheck, groups: list[list[str]] | None) -> None:
        assert run_check(UNGROUPED_TABLES_CHECK, self._stores(groups), Shelf) is None
