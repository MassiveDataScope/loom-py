"""IndexWriter: the loom-devtools index of one loom-kernel version, as a single SQLite file.

``IndexContents`` gathers what the pieces of ``index_build`` read from a
checkout; ``IndexWriter`` stores it in the tables of ``loom_devtools.index.schema``.
"""

from __future__ import annotations

import json
import os
import sqlite3
from collections import defaultdict
from collections.abc import Sequence
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Self

from packaging.version import Version

from loom_devtools.index.schema import (
    CHANGES_TABLE,
    CHECKS_TABLE,
    DOC_SECTIONS_FTS_TABLE,
    DOC_SECTIONS_TABLE,
    META_TABLE,
    RELATIONS_TABLE,
    SCHEMA_VERSION,
    SYMBOL_NAMES_TABLE,
    SYMBOLS_FTS_TABLE,
    SYMBOLS_TABLE,
    TABLES_DDL,
    MetaKey,
)
from loom_devtools.index_build.changelog import ChangeEntry, ChangelogHistory
from loom_devtools.index_build.check_catalog import CheckCatalog
from loom_devtools.index_build.docs_corpus import DocsCorpus
from loom_devtools.index_build.public_api import PublicApi, PublicSymbol
from loom_devtools.index_build.public_graph import CODEGRAPH_VERSION, PublicGraph, Relation
from loom_devtools.index_build.source import LoomSource


@dataclass(frozen=True, slots=True)
class IndexContents:
    """Everything one index holds.

    Args:
        loom_version: The loom-kernel version, normalised as in its wheel's name.
        codegraph_version: The CodeGraph release that produced *relations*.
        built_at: When the index was built.
        source: The parsed ``src/loom`` the symbols come from.
        api: Its public symbols.
        relations: The relations between their definitions.
        checks: Its deploy checks.
        docs: Its documentation sections.
        changes: Its breaking and behaviour changes, each with its version.
    """

    loom_version: str
    codegraph_version: str
    built_at: datetime
    source: LoomSource
    api: PublicApi
    relations: tuple[Relation, ...]
    checks: CheckCatalog
    docs: DocsCorpus
    changes: tuple[ChangeEntry, ...]

    @classmethod
    def read(cls, repo: Path, codegraph_db: Path, version: str, *, built_at: datetime) -> Self:
        """Read the checkout at *repo*, a git work tree, for loom-kernel *version*.

        Args:
            repo: The loom-py checkout.
            codegraph_db: The CodeGraph SQLite of its ``src``.
            version: The version being built; unreleased changes belong to it.
            built_at: When the index is built.

        Raises:
            subprocess.CalledProcessError: *repo* is not inside a git work tree.
            ValueError: The checkout's checks or extras cannot be read statically.
            packaging.version.InvalidVersion: *version* is not a version.
        """
        loom_version = str(Version(version))
        source = LoomSource.read(repo)
        api = PublicApi.read(repo, source)
        docs = DocsCorpus.read(repo / "docs")
        definitions = {symbol.defined_in for symbol in api.symbols}
        return cls(
            loom_version=loom_version,
            codegraph_version=CODEGRAPH_VERSION,
            built_at=built_at,
            source=source,
            api=api,
            relations=PublicGraph(codegraph_db).relations(among=definitions),
            checks=CheckCatalog.read(source, docs),
            docs=docs,
            changes=ChangelogHistory.from_repo(repo, loom_version).entries(),
        )


class IndexWriter:
    """Writes an index file, replacing whatever is at its path only once it is complete."""

    def __init__(self, path: Path) -> None:
        self._path = path

    def write(self, contents: IndexContents) -> None:
        """Write *contents* as one self-contained SQLite file: vacuumed, journal mode DELETE.

        Raises:
            ValueError: A change has no version.
            KeyError: A relation names a definition that no symbol has.
        """
        partial = self._path.with_name(f"{self._path.name}.partial")
        partial.unlink(missing_ok=True)
        try:
            with closing(sqlite3.connect(partial)) as connection:
                _IndexTables(connection).fill(contents)
                connection.execute("VACUUM")
                connection.execute("PRAGMA journal_mode=DELETE")
        except BaseException:
            partial.unlink(missing_ok=True)
            raise
        os.replace(partial, self._path)


class _IndexTables:
    """The tables of one new index, filled in a single transaction."""

    def __init__(self, connection: sqlite3.Connection) -> None:
        self._connection = connection

    def fill(self, contents: IndexContents) -> None:
        with self._connection:
            for statement in TABLES_DDL:
                self._connection.execute(statement)
            self._insert_meta(contents)
            self._insert_symbols(contents)
            self._insert_checks(contents.checks)
            self._insert_docs(contents.docs)
            self._insert_changes(contents.changes)
            for table in (SYMBOLS_FTS_TABLE, DOC_SECTIONS_FTS_TABLE):
                self._connection.execute(f"INSERT INTO {table} ({table}) VALUES ('optimize')")

    def _insert_meta(self, contents: IndexContents) -> None:
        meta = {
            MetaKey.LOOM_VERSION: contents.loom_version,
            MetaKey.SCHEMA_VERSION: str(SCHEMA_VERSION),
            MetaKey.CODEGRAPH_VERSION: contents.codegraph_version,
            MetaKey.BUILT_AT: contents.built_at.isoformat(timespec="seconds"),
        }
        self._connection.executemany(
            f"INSERT INTO {META_TABLE} (key, value) VALUES (?, ?)", meta.items()
        )

    def _insert_symbols(self, contents: IndexContents) -> None:
        names_by_definition: defaultdict[str, list[PublicSymbol]] = defaultdict(list)
        for symbol in contents.api.symbols:
            names_by_definition[symbol.defined_in].append(symbol)
        ids: dict[str, int] = {}
        for symbol_id, defined_in in enumerate(sorted(names_by_definition), start=1):
            ids[defined_in] = symbol_id
            self._insert_definition(
                symbol_id,
                contents.source.module_defining(defined_in),
                names_by_definition[defined_in],
            )
        self._connection.executemany(
            f"INSERT INTO {RELATIONS_TABLE} (source_symbol, target_symbol, kind) VALUES (?, ?, ?)",
            ((ids[each.source], ids[each.target], each.kind) for each in contents.relations),
        )

    def _insert_definition(
        self, symbol_id: int, module: str, names: Sequence[PublicSymbol]
    ) -> None:
        definition = names[0]
        self._connection.execute(
            f"INSERT INTO {SYMBOLS_TABLE} (id, defined_in, kind, module, signature, docstring, "
            "requires_extra) VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                symbol_id,
                definition.defined_in,
                definition.kind,
                module,
                definition.signature,
                definition.docstring,
                definition.definition_extra,
            ),
        )
        self._connection.executemany(
            f"INSERT INTO {SYMBOL_NAMES_TABLE} (qualified_name, symbol_id, module, requires_extra) "
            "VALUES (?, ?, ?, ?)",
            ((name.qualified_name, symbol_id, name.module, name.requires_extra) for name in names),
        )
        self._connection.execute(
            f"INSERT INTO {SYMBOLS_FTS_TABLE} (rowid, names, signature, docstring) "
            "VALUES (?, ?, ?, ?)",
            (
                symbol_id,
                " ".join(name.qualified_name for name in names),
                definition.signature,
                definition.docstring,
            ),
        )

    def _insert_checks(self, checks: CheckCatalog) -> None:
        self._connection.executemany(
            f"INSERT INTO {CHECKS_TABLE} (id, level, area, module, summary, area_summary, "
            "docs_slug) VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                (
                    check.id,
                    check.level,
                    check.area,
                    check.module,
                    check.summary,
                    check.area_summary,
                    check.docs_slug,
                )
                for check in checks.checks
            ),
        )

    def _insert_docs(self, docs: DocsCorpus) -> None:
        self._connection.executemany(
            f"INSERT INTO {DOC_SECTIONS_TABLE} (id, slug, page_title, heading, level, body) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            (
                (
                    row_id,
                    section.slug,
                    section.page_title,
                    section.heading,
                    section.level,
                    section.body,
                )
                for row_id, section in enumerate(docs.sections, start=1)
            ),
        )
        self._connection.execute(
            f"INSERT INTO {DOC_SECTIONS_FTS_TABLE} ({DOC_SECTIONS_FTS_TABLE}) VALUES ('rebuild')"
        )

    def _insert_changes(self, changes: Sequence[ChangeEntry]) -> None:
        for change in changes:
            version = change.version
            if version is None:
                raise ValueError(f"a change has no version: {change.text}")
            self._connection.execute(
                f"INSERT INTO {CHANGES_TABLE} (version, major, minor, patch, pre, kind, area, "
                "summary, migrations) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    str(version),
                    version.major,
                    version.minor,
                    version.micro,
                    "".join(map(str, version.pre)) if version.pre else None,
                    change.kind,
                    change.area,
                    change.summary,
                    json.dumps(change.migrations, ensure_ascii=False),
                ),
            )
