"""Tables of the loom-devtools index and the schema version they make up.

The single owner of table names: the writer, the reader and the build hook all
take them from here. Standard library only, because the build hook loads this
file by path, in a build environment where loom_devtools is not installed.
"""

from __future__ import annotations

from enum import StrEnum
from typing import Final

SCHEMA_VERSION: Final = 1
"""Version of the table layout below; a reader refuses an index built with another."""

META_TABLE: Final = "meta"
"""Key and value pairs that describe the index itself."""

SYMBOLS_TABLE: Final = "symbols"
SYMBOL_NAMES_TABLE: Final = "symbol_names"
SYMBOLS_FTS_TABLE: Final = "symbols_fts"
RELATIONS_TABLE: Final = "relations"
CHECKS_TABLE: Final = "checks"
DOC_SECTIONS_TABLE: Final = "doc_sections"
DOC_SECTIONS_FTS_TABLE: Final = "doc_sections_fts"
CHANGES_TABLE: Final = "changes"

META_DDL: Final = f"CREATE TABLE {META_TABLE} (key TEXT PRIMARY KEY, value TEXT NOT NULL)"


class MetaKey(StrEnum):
    """The keys of the ``meta`` table."""

    LOOM_VERSION = "loom_version"
    SCHEMA_VERSION = "schema_version"
    CODEGRAPH_VERSION = "codegraph_version"
    BUILT_AT = "built_at"


TABLES_DDL: Final = (
    META_DDL,
    f"""CREATE TABLE {SYMBOLS_TABLE} (
        id INTEGER PRIMARY KEY,
        defined_in TEXT NOT NULL UNIQUE,
        kind TEXT NOT NULL,
        module TEXT NOT NULL,
        signature TEXT NOT NULL,
        docstring TEXT,
        requires_extra TEXT
    )""",
    f"""CREATE TABLE {SYMBOL_NAMES_TABLE} (
        qualified_name TEXT PRIMARY KEY,
        symbol_id INTEGER NOT NULL REFERENCES {SYMBOLS_TABLE} (id),
        module TEXT NOT NULL,
        requires_extra TEXT
    ) WITHOUT ROWID""",
    f"CREATE INDEX symbol_names_by_symbol ON {SYMBOL_NAMES_TABLE} (symbol_id)",
    f"CREATE VIRTUAL TABLE {SYMBOLS_FTS_TABLE} USING fts5(names, signature, docstring, content='')",
    f"""CREATE TABLE {RELATIONS_TABLE} (
        source_symbol INTEGER NOT NULL REFERENCES {SYMBOLS_TABLE} (id),
        target_symbol INTEGER NOT NULL REFERENCES {SYMBOLS_TABLE} (id),
        kind TEXT NOT NULL,
        PRIMARY KEY (source_symbol, target_symbol, kind)
    ) WITHOUT ROWID""",
    f"""CREATE TABLE {CHECKS_TABLE} (
        id TEXT PRIMARY KEY,
        level TEXT NOT NULL,
        area TEXT NOT NULL,
        module TEXT NOT NULL,
        summary TEXT,
        area_summary TEXT,
        docs_slug TEXT
    )""",
    f"""CREATE TABLE {DOC_SECTIONS_TABLE} (
        id INTEGER PRIMARY KEY,
        slug TEXT NOT NULL UNIQUE,
        page_title TEXT NOT NULL,
        heading TEXT NOT NULL,
        level INTEGER NOT NULL,
        body TEXT NOT NULL
    )""",
    f"""CREATE VIRTUAL TABLE {DOC_SECTIONS_FTS_TABLE} USING fts5(
        page_title, heading, body,
        content='{DOC_SECTIONS_TABLE}', content_rowid='id', tokenize='porter unicode61'
    )""",
    f"""CREATE TABLE {CHANGES_TABLE} (
        id INTEGER PRIMARY KEY,
        version TEXT NOT NULL,
        major INTEGER NOT NULL,
        minor INTEGER NOT NULL,
        patch INTEGER NOT NULL,
        pre TEXT,
        kind TEXT NOT NULL,
        area TEXT,
        summary TEXT NOT NULL,
        migrations TEXT NOT NULL
    )""",
)
"""Every table of the index, in creation order.

- ``symbols``: one row per definition, public or a private one that a public
  path re-exports. ``module`` is the module that defines it, and
  ``requires_extra`` the extra that module needs.
- ``symbol_names``: every public path, pointing to its definition; ``module``
  is the public module the path goes through, and ``requires_extra`` the extra
  importing by that path needs: the exporter's for a re-export when it has one.
- ``symbols_fts``: one row per definition (``rowid`` = ``symbols.id``), with
  its public names, separated by spaces, its signature and its docstring.
  Contentless: it matches and ranks, but its columns read as ``NULL``.
- ``relations``: extends, instantiates and calls edges between ``symbols`` rows.
- ``checks``: the deploy check catalogue.
- ``doc_sections`` and ``doc_sections_fts``, its external-content full-text index.
- ``changes``: breaking and behaviour changes, in changelog order;
  ``version`` is normalised and ``pre`` is its pre-release part (``rc1``) or
  ``NULL``. ``migrations`` is a JSON array of strings, whole and in order.
"""
