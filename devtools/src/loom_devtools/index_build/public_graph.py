"""The relations between symbols of src/loom, read from a CodeGraph SQLite.

CodeGraph 0.9.3 indexes every file it is given, private code included, and
names a symbol by its path inside its file (``Engine::build``). PublicGraph
keeps the extends, instantiates and calls edges between the definitions it is
given, under their dotted names (``loom.core.engine.Engine.build``). Which
definitions are public is PublicApi's rule, not this module's. It only reads.
"""

from __future__ import annotations

import sqlite3
from collections.abc import Collection, Mapping
from contextlib import closing
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path, PurePosixPath
from typing import Final

CODEGRAPH_VERSION: Final = "0.9.3"
"""The CodeGraph release whose SQLite PublicGraph reads, as devtools/codegraph pins it."""

COLUMNS_READ: Final[Mapping[str, tuple[str, ...]]] = {
    "nodes": ("id", "kind", "qualified_name", "file_path"),
    "edges": ("source", "target", "kind"),
}
"""The tables and columns of a CodeGraph SQLite that PublicGraph reads."""

_SOURCE_ROOT: Final = PurePosixPath("src")
_PACKAGE: Final = "loom"
_PACKAGE_FILE: Final = "__init__"


class CodeGraphSchemaError(Exception):
    """A CodeGraph SQLite lacks a table or a column that PublicGraph reads."""


class CodeGraphIntegrityError(Exception):
    """A CodeGraph SQLite is damaged, or holds a view or a trigger CodeGraph does not write."""


class RelationKind(StrEnum):
    """The CodeGraph edge kinds the index keeps."""

    EXTENDS = "extends"
    INSTANTIATES = "instantiates"
    CALLS = "calls"


@dataclass(frozen=True, slots=True, order=True)
class Relation:
    """One edge between two definitions, by their dotted names."""

    source: str
    target: str
    kind: RelationKind


@dataclass(frozen=True, slots=True)
class CodeGraphSymbol:
    """A symbol as CodeGraph names it: its file and its path inside that file."""

    file_path: str
    qualified_name: str

    @property
    def dotted_name(self) -> str | None:
        """The dotted name of the symbol, or ``None`` outside the ``.py`` files of ``src/loom``.

        ``__init__.py`` stands for its package.
        """
        path = PurePosixPath(self.file_path)
        if path.suffix != ".py" or not path.is_relative_to(_SOURCE_ROOT / _PACKAGE):
            return None
        modules = path.relative_to(_SOURCE_ROOT).with_suffix("").parts
        if modules[-1] == _PACKAGE_FILE:
            modules = modules[:-1]
        return ".".join((*modules, *self.qualified_name.split("::")))


@dataclass(frozen=True, slots=True)
class CodeGraphEdge:
    """An edge of a kind the index keeps, between two CodeGraph symbols."""

    kind: RelationKind
    source: CodeGraphSymbol
    target: CodeGraphSymbol

    def relation_among(self, definitions: Collection[str]) -> Relation | None:
        """The edge by dotted names, or ``None`` unless both ends are in *definitions*.

        An edge from a symbol to itself is ``None`` too. CodeGraph resolves a
        call by name, so ``entry_point.load()`` inside ``load`` reads as
        recursion; a real recursive call tells an agent nothing either.
        """
        source = self.source.dotted_name
        target = self.target.dotted_name
        if source is None or target is None or source == target:
            return None
        if source not in definitions or target not in definitions:
            return None
        return Relation(source, target, self.kind)


class PublicGraph:
    """The relations in one CodeGraph SQLite, opened read-only on each read."""

    def __init__(self, codegraph_db: Path) -> None:
        self._codegraph_db = codegraph_db

    def relations(self, among: Collection[str]) -> tuple[Relation, ...]:
        """The relations with both ends in *among*, sorted and without duplicates.

        Args:
            among: Dotted names of the definitions to keep: those of
                ``PublicSymbol.defined_in``, private ones re-exported included.

        Raises:
            CodeGraphIntegrityError: The SQLite is damaged or holds a view or a trigger.
            CodeGraphSchemaError: The SQLite lacks a table or column read here.
        """
        definitions = frozenset(among)
        found = {
            relation
            for edge in self._edges()
            if (relation := edge.relation_among(definitions)) is not None
        }
        return tuple(sorted(found))

    def _edges(self) -> list[CodeGraphEdge]:
        uri = f"{self._codegraph_db.resolve().as_uri()}?mode=ro"
        with closing(sqlite3.connect(uri, uri=True)) as connection:
            # The SQLite comes from another CI job. No function its schema
            # names runs here, and it is checked whole before it is read.
            connection.execute("PRAGMA trusted_schema=OFF")
            self._check_integrity(connection)
            missing = _missing_columns(connection)
            if missing:
                raise CodeGraphSchemaError(
                    f"{self._codegraph_db} is not a CodeGraph {CODEGRAPH_VERSION} SQLite: "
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

    def _check_integrity(self, connection: sqlite3.Connection) -> None:
        try:
            verdict = connection.execute("PRAGMA quick_check").fetchall()
            executable = connection.execute(
                _FOREIGN_VIEWS_AND_TRIGGERS, _CODEGRAPH_TRIGGERS
            ).fetchall()
        except sqlite3.DatabaseError as exc:
            raise CodeGraphIntegrityError(
                f"{self._codegraph_db} fails its integrity check: {exc}"
            ) from exc
        if verdict != [("ok",)]:
            raise CodeGraphIntegrityError(
                f"{self._codegraph_db} fails its integrity check: {verdict[0][0]}"
            )
        if executable:
            names = ", ".join(f"{kind} {name}" for kind, name in executable)
            raise CodeGraphIntegrityError(
                f"{self._codegraph_db} holds a view or a trigger CodeGraph does not write: {names}"
            )


_CODEGRAPH_TRIGGERS: Final = ("nodes_ai", "nodes_ad", "nodes_au")
"""The triggers CodeGraph 0.9.3 writes to keep its search table in step with ``nodes``.

They fire on writes only, and PublicGraph opens the file read-only.
"""

_FOREIGN_VIEWS_AND_TRIGGERS: Final = f"""
    SELECT type, name FROM sqlite_master
    WHERE type = 'view'
       OR (type = 'trigger' AND name NOT IN ({", ".join("?" for _ in _CODEGRAPH_TRIGGERS)}))
    ORDER BY type, name
"""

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
