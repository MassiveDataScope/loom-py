"""Index files for tests, written straight with the DDL of ``loom_devtools.index.schema``."""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Mapping, Sequence
from contextlib import closing
from dataclasses import dataclass, field
from pathlib import Path

from packaging.version import Version

from loom_devtools.index.schema import (
    CHANGES_TABLE,
    CHECKS_TABLE,
    DOC_SECTIONS_FTS_TABLE,
    DOC_SECTIONS_TABLE,
    META_DDL,
    META_TABLE,
    RELATIONS_TABLE,
    SCHEMA_VERSION,
    SYMBOL_NAMES_TABLE,
    SYMBOLS_FTS_TABLE,
    SYMBOLS_TABLE,
    TABLES_DDL,
    MetaKey,
)


def write_meta_only_index(path: Path, loom_version: str) -> Path:
    """Write at *path* an index holding only ``meta``, built for *loom_version*."""
    path.parent.mkdir(parents=True, exist_ok=True)
    meta = {MetaKey.LOOM_VERSION: loom_version, MetaKey.SCHEMA_VERSION: str(SCHEMA_VERSION)}
    with closing(sqlite3.connect(path)) as connection, connection:
        connection.execute(META_DDL)
        connection.executemany(f"INSERT INTO {META_TABLE} VALUES (?, ?)", meta.items())
    return path


@dataclass
class SmallIndex:
    """The rows of a small index, added one by one and written in one go.

    Args:
        loom_version: The ``meta.loom_version`` written.
        schema_version: The ``meta.schema_version`` written.
    """

    loom_version: str = "12.0.0"
    schema_version: int = SCHEMA_VERSION
    _statements: list[tuple[str, tuple[object, ...]]] = field(default_factory=list, init=False)
    _symbol_count: int = field(default=0, init=False)
    _section_count: int = field(default=0, init=False)

    def add_symbol(
        self,
        defined_in: str,
        names: Sequence[str],
        *,
        kind: str = "function",
        signature: str = "",
        docstring: str | None = None,
        requires_extra: str | None = None,
        name_extras: Mapping[str, str | None] | None = None,
    ) -> int:
        """Add a definition with its public *names*; returns its id.

        Each name needs *requires_extra*, the definition's, unless *name_extras* gives its own.
        """
        self._symbol_count += 1
        symbol_id = self._symbol_count
        module = defined_in.rpartition(".")[0]
        self._add(
            f"INSERT INTO {SYMBOLS_TABLE} VALUES (?, ?, ?, ?, ?, ?, ?)",
            symbol_id,
            defined_in,
            kind,
            module,
            signature,
            docstring,
            requires_extra,
        )
        for name in names:
            self._add(
                f"INSERT INTO {SYMBOL_NAMES_TABLE} VALUES (?, ?, ?, ?)",
                name,
                symbol_id,
                name.rpartition(".")[0],
                (name_extras or {}).get(name, requires_extra),
            )
        self._add(
            f"INSERT INTO {SYMBOLS_FTS_TABLE} (rowid, names, signature, docstring) "
            "VALUES (?, ?, ?, ?)",
            symbol_id,
            " ".join(names),
            signature,
            docstring,
        )
        return symbol_id

    def add_relation(self, source: int, target: int, kind: str) -> None:
        """Add a *kind* edge from symbol *source* to symbol *target*."""
        self._add(f"INSERT INTO {RELATIONS_TABLE} VALUES (?, ?, ?)", source, target, kind)

    def add_check(
        self,
        check_id: str,
        *,
        level: str = "error",
        summary: str | None = None,
        area_summary: str | None = None,
        docs_slug: str | None = None,
    ) -> None:
        """Add a deploy check; its area is the id without its last part."""
        area = check_id.rpartition(".")[0]
        self._add(
            f"INSERT INTO {CHECKS_TABLE} VALUES (?, ?, ?, ?, ?, ?, ?)",
            check_id,
            level,
            area,
            f"{area}.checks",
            summary,
            area_summary,
            docs_slug,
        )

    def add_section(
        self, slug: str, page_title: str, heading: str, body: str, *, level: int = 2
    ) -> None:
        """Add a documentation section, after the ones already added."""
        self._section_count += 1
        self._add(
            f"INSERT INTO {DOC_SECTIONS_TABLE} VALUES (?, ?, ?, ?, ?, ?)",
            self._section_count,
            slug,
            page_title,
            heading,
            level,
            body,
        )

    def add_change(
        self,
        version: str,
        summary: str,
        *,
        kind: str = "breaking",
        area: str | None = None,
        migrations: Sequence[str] = (),
    ) -> None:
        """Add a change of *version*, after the ones already added."""
        parsed = Version(version)
        self._add(
            f"INSERT INTO {CHANGES_TABLE} (version, major, minor, patch, pre, kind, area, "
            "summary, migrations) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            str(parsed),
            parsed.major,
            parsed.minor,
            parsed.micro,
            "".join(map(str, parsed.pre)) if parsed.pre else None,
            kind,
            area,
            summary,
            json.dumps(list(migrations)),
        )

    def write(self, path: Path) -> Path:
        """Write every table, with the rows added so far, to a new file at *path*."""
        path.parent.mkdir(parents=True, exist_ok=True)
        meta = {
            MetaKey.LOOM_VERSION: self.loom_version,
            MetaKey.SCHEMA_VERSION: str(self.schema_version),
            MetaKey.CODEGRAPH_VERSION: "0.9.3",
            MetaKey.BUILT_AT: "2026-12-14T09:30:00+00:00",
        }
        with closing(sqlite3.connect(path)) as connection, connection:
            for statement in TABLES_DDL:
                connection.execute(statement)
            connection.executemany(f"INSERT INTO {META_TABLE} VALUES (?, ?)", meta.items())
            for statement, parameters in self._statements:
                connection.execute(statement, parameters)
            docs_fts = DOC_SECTIONS_FTS_TABLE
            connection.execute(f"INSERT INTO {docs_fts} ({docs_fts}) VALUES ('rebuild')")
        return path

    def _add(self, statement: str, *parameters: object) -> None:
        self._statements.append((statement, parameters))
