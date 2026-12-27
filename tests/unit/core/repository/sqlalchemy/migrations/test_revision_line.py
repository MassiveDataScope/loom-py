"""A default owner's revision lines, with no database."""

from __future__ import annotations

import pytest
from sqlalchemy import String

from loom.stores.sqlalchemy.encrypted import EncryptedText
from loom.stores.sqlalchemy.migrations import RevisionKind, RevisionLine
from loom.stores.sqlalchemy.migrations.revision_line import StructureLine
from loom.stores.sqlalchemy.rls import SchemaNames
from tests.unit.core.repository.sqlalchemy.migrations.conftest import SCHEMA, StoreBuilder

NAMES = SchemaNames.derived(SCHEMA)


class TestVersionTable:
    @pytest.mark.parametrize(
        ("kind", "table"),
        [
            (RevisionKind.STRUCTURE, NAMES.version_table),
            (RevisionKind.DATA, NAMES.data_version_table),
        ],
        ids=str,
    )
    def test_each_kind_records_in_its_configured_table(
        self, build_store: StoreBuilder, kind: RevisionKind, table: str
    ) -> None:
        assert RevisionLine.from_store(build_store(), kind, read_only=False).version_table == table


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


class TestRenderItem:
    @pytest.mark.parametrize(
        ("column_type", "written"),
        [
            (EncryptedText(table="accounts", column="iban", cipher=None), "sa.LargeBinary()"),
            (String(), False),
        ],
        ids=["encrypted", "ordinary"],
    )
    def test_a_revision_names_no_type_of_loom(
        self, structure_line: StructureLine, column_type: object, written: str | bool
    ) -> None:
        assert structure_line.render_item("type", column_type, None) == written
