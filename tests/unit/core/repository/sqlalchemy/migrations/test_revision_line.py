"""A default owner's revision lines, with no database."""

from __future__ import annotations

import pytest

from loom.stores.sqlalchemy.migrations import RevisionKind, RevisionLine
from loom.stores.sqlalchemy.rls import SchemaNames
from tests.unit.core.repository.sqlalchemy.migrations.conftest import SCHEMA, StoreBuilder

NAMES = SchemaNames.derived(SCHEMA)


@pytest.fixture(params=list(RevisionKind), ids=str)
def line(request: pytest.FixtureRequest, build_store: StoreBuilder) -> RevisionLine:
    return RevisionLine.from_store(build_store(), request.param)


class TestVersionTable:
    def test_each_kind_records_in_its_configured_table(self, line: RevisionLine) -> None:
        tables = {
            RevisionKind.STRUCTURE: NAMES.version_table,
            RevisionKind.DATA: NAMES.data_version_table,
        }

        assert line.version_table == tables[line.kind]


class TestIncludeObject:
    @pytest.mark.parametrize(
        ("name", "type_", "reflected", "compare_to", "included"),
        [
            ("orphan", "table", True, None, False),
            (NAMES.version_table, "table", True, object(), False),
            (NAMES.data_version_table, "table", False, object(), False),
            ("v_struct", "table", False, object(), True),
            ("notes", "table", True, object(), True),
            ("notes", "table", False, None, True),
            ("body", "column", True, None, True),
        ],
        ids=[
            "undeclared-table",
            "structure-version-table",
            "data-version-table",
            "unconfigured-version-name",
            "declared-table",
            "new-table",
            "column",
        ],
    )
    def test_autogenerate_leaves_version_tables_and_undeclared_tables_alone(
        self,
        line: RevisionLine,
        name: str,
        type_: str,
        reflected: bool,
        compare_to: object,
        included: bool,
    ) -> None:
        assert line.include_object(None, name, type_, reflected, compare_to) is included
