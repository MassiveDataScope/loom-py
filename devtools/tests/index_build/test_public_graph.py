"""PublicGraph: the relations between public symbols of src/loom in a CodeGraph SQLite.

The fixture ``tests/fixtures/codegraph/codegraph.db`` is real CodeGraph 0.9.3
output over the miniature package next to it. Regenerate it from devtools/ with
``scripts/build-index.sh codegraph tests/fixtures/codegraph/codegraph.db
tests/fixtures/codegraph/minipkg`` after ``npm ci --ignore-scripts`` in
``codegraph/``.
"""

from __future__ import annotations

import json
import re
import sqlite3
from contextlib import closing
from pathlib import Path

import pytest

from loom_devtools.index_build import public_graph
from loom_devtools.index_build.public_api import PublicApi
from loom_devtools.index_build.public_graph import (
    CodeGraphIntegrityError,
    CodeGraphSchemaError,
    CodeGraphSymbol,
    PublicGraph,
    Relation,
    RelationKind,
)

FIXTURE = Path(__file__).parent.parent / "fixtures" / "codegraph" / "codegraph.db"
MINIPKG = FIXTURE.parent / "minipkg"
DEVTOOLS = Path(__file__).resolve().parents[2]

COLUMNS_READ = {
    "nodes": ("id", "kind", "qualified_name", "file_path"),
    "edges": ("source", "target", "kind"),
}
"""What PublicGraph reads from CodeGraph 0.9.3; a release that drops any of these breaks it."""


def _empty_codegraph(tmp_path: Path, lacking: str | None = None) -> Path:
    """A SQLite with exactly the columns read and no rows, minus ``table`` or ``table.column``."""
    path = tmp_path / "codegraph.db"
    with closing(sqlite3.connect(path)) as connection:
        for table, columns in COLUMNS_READ.items():
            kept = [column for column in columns if f"{table}.{column}" != lacking]
            if table != lacking:
                connection.execute(f"CREATE TABLE {table} ({', '.join(kept)})")
    return path


_PARTS_READ = [
    *COLUMNS_READ,
    *(f"{table}.{column}" for table, columns in COLUMNS_READ.items() for column in columns),
]


@pytest.fixture(scope="module")
def public_definitions() -> frozenset[str]:
    """Where each public symbol of the miniature package is defined, as PublicApi reads it."""
    return frozenset(symbol.defined_in for symbol in PublicApi.read(MINIPKG).symbols)


class TestPublicGraph:
    def test_relations_are_the_deduplicated_edges_among_the_given_definitions(
        self, public_definitions: frozenset[str]
    ) -> None:
        graph = PublicGraph(FIXTURE)

        relations = graph.relations(among=public_definitions)

        assert relations == (
            Relation(
                "loom.core._internal.store.Store", "loom.core.base.Base", RelationKind.EXTENDS
            ),
            Relation(
                "loom.core._private.hidden", "loom.core.base.Base.describe", RelationKind.CALLS
            ),
            Relation("loom.core.engine.Engine", "loom.core.base.Base", RelationKind.EXTENDS),
            Relation(
                "loom.core.engine.Engine.__init__",
                "loom.core._internal.store.Store",
                RelationKind.INSTANTIATES,
            ),
            Relation(
                "loom.core.engine.Engine.__init__", "loom.core.base.Base", RelationKind.INSTANTIATES
            ),
            Relation(
                "loom.core.engine.Engine.build", "loom.core._private.hidden", RelationKind.CALLS
            ),
            Relation(
                "loom.core.engine.Engine.build",
                "loom.core.engine.Engine",
                RelationKind.INSTANTIATES,
            ),
            Relation(
                "loom.core.engine.Engine.run", "loom.core.base.Base.describe", RelationKind.CALLS
            ),
            Relation("loom.start", "loom.core.engine.Engine.build", RelationKind.CALLS),
            Relation("loom.start", "loom.core.engine.Engine.run", RelationKind.CALLS),
        )

    def test_relations_among_a_few_definitions_drop_the_others(self) -> None:
        graph = PublicGraph(FIXTURE)

        relations = graph.relations(among={"loom.start", "loom.core.engine.Engine.build"})

        assert relations == (
            Relation("loom.start", "loom.core.engine.Engine.build", RelationKind.CALLS),
        )

    def test_a_recursive_call_is_no_relation(self) -> None:
        graph = PublicGraph(FIXTURE)

        relations = graph.relations(among={"loom.core.base.countdown"})

        assert relations == ()

    def test_reading_leaves_the_fixture_a_single_file(self) -> None:
        PublicGraph(FIXTURE).relations(among=())

        assert sorted(each.name for each in FIXTURE.parent.glob("codegraph.db*")) == [
            "codegraph.db"
        ]


class TestCodeGraphContract:
    def test_the_codegraph_version_is_the_one_devtools_codegraph_locks(self) -> None:
        lock = json.loads((DEVTOOLS / "codegraph" / "package-lock.json").read_text("utf-8"))

        locked = lock["packages"]["node_modules/@colbymchenry/codegraph"]["version"]

        assert locked == public_graph.CODEGRAPH_VERSION

    def test_the_columns_read_are_the_pinned_ones(self) -> None:
        assert dict(public_graph.COLUMNS_READ) == COLUMNS_READ

    def test_the_columns_read_are_all_the_query_needs(self, tmp_path: Path) -> None:
        graph = PublicGraph(_empty_codegraph(tmp_path))

        relations = graph.relations(among=())

        assert relations == ()

    @pytest.mark.parametrize("lacking", _PARTS_READ)
    def test_a_missing_table_or_column_is_named(self, tmp_path: Path, lacking: str) -> None:
        graph = PublicGraph(_empty_codegraph(tmp_path, lacking))

        with pytest.raises(CodeGraphSchemaError, match=rf"missing {re.escape(lacking)}$"):
            graph.relations(among=())


class TestCodeGraphIntegrity:
    """The SQLite comes from another job: it is checked before a row of it is read."""

    @pytest.mark.parametrize(
        "statement",
        [
            "CREATE VIEW calls AS SELECT * FROM edges",
            "CREATE TRIGGER touched AFTER INSERT ON edges BEGIN SELECT 1; END",
        ],
        ids=["view", "trigger"],
    )
    def test_a_view_or_a_trigger_is_refused(self, tmp_path: Path, statement: str) -> None:
        path = _empty_codegraph(tmp_path)
        with closing(sqlite3.connect(path)) as connection:
            connection.execute(statement)

        with pytest.raises(CodeGraphIntegrityError, match="holds a view or a trigger"):
            PublicGraph(path).relations(among=())

    def test_the_triggers_codegraph_writes_are_accepted(self) -> None:
        with closing(sqlite3.connect(FIXTURE)) as connection:
            triggers = connection.execute(
                "SELECT name FROM sqlite_master WHERE type = 'trigger' ORDER BY name"
            ).fetchall()

        assert triggers == [("nodes_ad",), ("nodes_ai",), ("nodes_au",)]
        assert PublicGraph(FIXTURE).relations(among=()) == ()

    def test_a_damaged_file_is_refused(self, tmp_path: Path) -> None:
        damaged = tmp_path / "codegraph.db"
        data = bytearray(FIXTURE.read_bytes())
        page_size = int.from_bytes(data[16:18], "big")
        data[page_size : 3 * page_size] = b"\xff" * (2 * page_size)
        damaged.write_bytes(bytes(data))

        with pytest.raises(CodeGraphIntegrityError, match="fails its integrity check"):
            PublicGraph(damaged).relations(among=())


class TestCodeGraphSymbol:
    @pytest.mark.parametrize(
        ("file_path", "qualified_name", "dotted_name"),
        [
            ("src/loom/core/engine.py", "Engine::build", "loom.core.engine.Engine.build"),
            ("src/loom/__init__.py", "start", "loom.start"),
            ("src/loom/core/__init__.py", "Base", "loom.core.Base"),
            ("src/loom/core/_private.py", "hidden", "loom.core._private.hidden"),
            ("src/loom/core/_internal/store.py", "Store", "loom.core._internal.store.Store"),
            ("src/loom/core/engine.py", "_Helper::assist", "loom.core.engine._Helper.assist"),
            ("tests/unit/test_engine.py", "TestEngine", None),
            ("src/loomish/engine.py", "Engine", None),
            ("src/loom/core/queries/select.sql", "select", None),
        ],
        ids=[
            "method",
            "root package",
            "subpackage",
            "private module",
            "private package",
            "method of a private class",
            "outside src/loom",
            "another package",
            "not python",
        ],
    )
    def test_dotted_name(
        self, file_path: str, qualified_name: str, dotted_name: str | None
    ) -> None:
        symbol = CodeGraphSymbol(file_path, qualified_name)

        assert symbol.dotted_name == dotted_name
