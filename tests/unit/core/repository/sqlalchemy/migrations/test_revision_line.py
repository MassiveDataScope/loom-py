"""A default owner's revision lines, with no database."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import replace

import pytest

from loom.core.stores.migrations import RevisionKind
from loom.stores.sqlalchemy.migrations import RevisionLine
from loom.stores.sqlalchemy.rls import SchemaNames
from tests.unit.core.repository.sqlalchemy.migrations.conftest import StoreBuilder

NAMES = SchemaNames(
    guard="g_notes",
    readers="grp_r",
    writers="grp_w",
    version_table="v_struct",
    data_version_table="v_data",
)


LineBuilder = Callable[[RevisionKind], RevisionLine]


@pytest.fixture
def build_line(build_store: StoreBuilder) -> LineBuilder:
    """Build the line of a kind of the store ``s1``, whose version tables are named in ``NAMES``."""
    store = build_store()
    assert store.bootstrap is not None
    named = replace(store, bootstrap=replace(store.bootstrap, names=NAMES))
    return lambda kind: RevisionLine.from_store(named, kind)


class TestVersionTable:
    @pytest.mark.parametrize(
        ("kind", "table"),
        [(RevisionKind.STRUCTURE, "v_struct"), (RevisionKind.DATA, "v_data")],
        ids=["structure", "data"],
    )
    def test_each_kind_records_in_its_configured_table(
        self, build_line: LineBuilder, kind: RevisionKind, table: str
    ) -> None:
        assert build_line(kind).version_table == table


class TestIncludeObject:
    @pytest.mark.parametrize(
        ("name", "type_", "reflected", "compare_to", "included"),
        [
            ("orphan", "table", True, None, False),
            ("v_struct", "table", True, object(), False),
            ("v_data", "table", False, object(), False),
            ("alembic_version", "table", False, object(), True),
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
        build_line: LineBuilder,
        name: str,
        type_: str,
        reflected: bool,
        compare_to: object,
        included: bool,
    ) -> None:
        line = build_line(RevisionKind.STRUCTURE)

        assert line.include_object(None, name, type_, reflected, compare_to) is included
