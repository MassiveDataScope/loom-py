"""PublicGraph: the relations between public symbols of src/loom in a CodeGraph SQLite.

The fixture ``tests/fixtures/codegraph/codegraph.db`` is real CodeGraph 0.9.3
output over the miniature package next to it. Regenerate it from devtools/ with
``scripts/build-index.sh tests/fixtures/codegraph/codegraph.db
tests/fixtures/codegraph/minipkg`` after ``npm ci --ignore-scripts`` in
``codegraph/``.
"""

from __future__ import annotations

import re
import sqlite3
from contextlib import closing
from pathlib import Path

import pytest

from loom_devtools.index_build import public_graph
from loom_devtools.index_build.public_graph import (
    CodeGraphSchemaError,
    CodeGraphSymbol,
    PublicGraph,
    Relation,
    RelationKind,
)

FIXTURE = Path(__file__).parent.parent / "fixtures" / "codegraph" / "codegraph.db"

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


class TestPublicGraph:
    def test_relations_are_the_deduplicated_edges_between_public_symbols(self) -> None:
        graph = PublicGraph(FIXTURE)

        relations = graph.relations()

        assert relations == (
            Relation("loom.core.engine.Engine", "loom.core.base.Base", RelationKind.EXTENDS),
            Relation(
                "loom.core.engine.Engine.__init__", "loom.core.base.Base", RelationKind.INSTANTIATES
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

    def test_relations_among_allowed_names_drop_the_others(self) -> None:
        graph = PublicGraph(FIXTURE)

        relations = graph.relations(among={"loom.start", "loom.core.engine.Engine.build"})

        assert relations == (
            Relation("loom.start", "loom.core.engine.Engine.build", RelationKind.CALLS),
        )

    def test_reading_leaves_the_fixture_a_single_file(self) -> None:
        PublicGraph(FIXTURE).relations()

        assert sorted(each.name for each in FIXTURE.parent.glob("codegraph.db*")) == [
            "codegraph.db"
        ]


class TestCodeGraphContract:
    def test_the_columns_read_are_the_pinned_ones(self) -> None:
        assert dict(public_graph.COLUMNS_READ) == COLUMNS_READ

    def test_the_columns_read_are_all_the_query_needs(self, tmp_path: Path) -> None:
        graph = PublicGraph(_empty_codegraph(tmp_path))

        relations = graph.relations()

        assert relations == ()

    @pytest.mark.parametrize("lacking", _PARTS_READ)
    def test_a_missing_table_or_column_is_named(self, tmp_path: Path, lacking: str) -> None:
        graph = PublicGraph(_empty_codegraph(tmp_path, lacking))

        with pytest.raises(CodeGraphSchemaError, match=rf"missing {re.escape(lacking)}$"):
            graph.relations()


class TestCodeGraphSymbol:
    @pytest.mark.parametrize(
        ("file_path", "qualified_name", "public_name"),
        [
            ("src/loom/core/engine.py", "Engine::build", "loom.core.engine.Engine.build"),
            ("src/loom/__init__.py", "start", "loom.start"),
            ("src/loom/core/__init__.py", "Base", "loom.core.Base"),
            ("src/loom/core/_private.py", "hidden", None),
            ("src/loom/core/_internal/store.py", "Store", None),
            ("src/loom/core/engine.py", "_Helper::assist", None),
            ("src/loom/core/engine.py", "_make_local::Local", None),
            ("src/loom/core/engine.py", "Engine::__init__", "loom.core.engine.Engine.__init__"),
            ("src/loom/core/engine.py", "Engine::__eq__", None),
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
            "class inside a private function",
            "constructor",
            "other dunder",
            "outside src/loom",
            "another package",
            "not python",
        ],
    )
    def test_public_name(
        self, file_path: str, qualified_name: str, public_name: str | None
    ) -> None:
        symbol = CodeGraphSymbol(file_path, qualified_name)

        assert symbol.public_name == public_name
