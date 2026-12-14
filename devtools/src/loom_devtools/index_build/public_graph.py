"""The relations between public symbols of src/loom, read from a CodeGraph SQLite.

CodeGraph 0.9.3 indexes every file it is given, private code included, and
names a symbol by its path inside its file (``Engine::build``). PublicGraph
keeps the extends, instantiates and calls edges whose two ends are public,
under their dotted names (``loom.core.engine.Engine.build``). It only reads.
"""

from __future__ import annotations

import sqlite3
from collections.abc import Collection, Mapping
from contextlib import closing
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path, PurePosixPath
from typing import Final

COLUMNS_READ: Final[Mapping[str, tuple[str, ...]]] = {
    "nodes": ("id", "kind", "qualified_name", "file_path"),
    "edges": ("source", "target", "kind"),
}
"""The tables and columns of a CodeGraph SQLite that PublicGraph reads."""

_SOURCE_ROOT: Final = PurePosixPath("src")
_PACKAGE: Final = "loom"
_CONSTRUCTOR: Final = "__init__"


class CodeGraphSchemaError(Exception):
    """A CodeGraph SQLite lacks a table or a column that PublicGraph reads."""


class RelationKind(StrEnum):
    """The CodeGraph edge kinds the index keeps."""

    EXTENDS = "extends"
    INSTANTIATES = "instantiates"
    CALLS = "calls"


@dataclass(frozen=True, slots=True, order=True)
class Relation:
    """One edge between two public symbols, by their dotted names."""

    source: str
    target: str
    kind: RelationKind


@dataclass(frozen=True, slots=True)
class CodeGraphSymbol:
    """A symbol as CodeGraph names it: its file and its path inside that file."""

    file_path: str
    qualified_name: str

    @property
    def public_name(self) -> str | None:
        """The dotted name of the symbol, or ``None`` when it is not public.

        Public means defined in a ``.py`` file under ``src/loom``, with no
        package, module or name segment starting with ``_`` other than
        ``__init__``: ``__init__.py`` stands for its package, and a
        constructor is public.
        """
        path = PurePosixPath(self.file_path)
        if path.suffix != ".py" or not path.is_relative_to(_SOURCE_ROOT / _PACKAGE):
            return None
        modules = path.relative_to(_SOURCE_ROOT).with_suffix("").parts
        if modules[-1] == "__init__":
            modules = modules[:-1]
        segments = (*modules, *self.qualified_name.split("::"))
        if any(segment.startswith("_") and segment != _CONSTRUCTOR for segment in segments):
            return None
        return ".".join(segments)


@dataclass(frozen=True, slots=True)
class CodeGraphEdge:
    """An edge of a kind the index keeps, between two CodeGraph symbols."""

    kind: RelationKind
    source: CodeGraphSymbol
    target: CodeGraphSymbol

    @property
    def public_relation(self) -> Relation | None:
        """The edge between public names, or ``None`` if an end is private.

        An edge from a symbol to itself is ``None`` too. CodeGraph resolves a
        call by name, so ``entry_point.load()`` inside ``load`` reads as
        recursion; a real recursive call tells an agent nothing either.
        """
        source = self.source.public_name
        target = self.target.public_name
        if source is None or target is None or source == target:
            return None
        return Relation(source, target, self.kind)


class PublicGraph:
    """The public relations in one CodeGraph SQLite, opened read-only on each read."""

    def __init__(self, codegraph_db: Path) -> None:
        self._codegraph_db = codegraph_db

    def relations(self, among: Collection[str] | None = None) -> tuple[Relation, ...]:
        """The relations between public symbols, sorted and without duplicates.

        Args:
            among: When given, keep only the relations with both ends in it.

        Raises:
            CodeGraphSchemaError: The SQLite lacks a table or column read here.
        """
        found = {
            relation for edge in self._edges() if (relation := edge.public_relation) is not None
        }
        if among is not None:
            allowed = set(among)
            found = {each for each in found if {each.source, each.target} <= allowed}
        return tuple(sorted(found))

    def _edges(self) -> list[CodeGraphEdge]:
        uri = f"{self._codegraph_db.resolve().as_uri()}?mode=ro"
        with closing(sqlite3.connect(uri, uri=True)) as connection:
            missing = _missing_columns(connection)
            if missing:
                raise CodeGraphSchemaError(
                    f"{self._codegraph_db} is not a CodeGraph 0.9.3 SQLite: "
                    f"missing {', '.join(missing)}"
                )
            rows = connection.execute(_KEPT_EDGES, tuple(RelationKind)).fetchall()
        return [
            CodeGraphEdge(
                RelationKind(kind),
                CodeGraphSymbol(source_file, source_name),
                CodeGraphSymbol(target_file, target_name),
            )
            for kind, source_file, source_name, target_file, target_name in rows
        ]


_KEPT_EDGES: Final = f"""
    SELECT edges.kind, source.file_path, source.qualified_name,
           target.file_path, target.qualified_name
    FROM edges
    JOIN nodes AS source ON source.id = edges.source
    JOIN nodes AS target ON target.id = edges.target
    WHERE edges.kind IN ({", ".join("?" for _ in RelationKind)})
      AND source.kind NOT IN ('import', 'file')
      AND target.kind NOT IN ('import', 'file')
"""


def _missing_columns(connection: sqlite3.Connection) -> list[str]:
    """``table`` or ``table.column`` for each part of COLUMNS_READ the SQLite lacks."""
    missing: list[str] = []
    for table, columns in COLUMNS_READ.items():
        present = {row[1] for row in connection.execute(f"PRAGMA table_info({table})")}
        if not present:
            missing.append(table)
            continue
        missing.extend(f"{table}.{column}" for column in columns if column not in present)
    return missing
