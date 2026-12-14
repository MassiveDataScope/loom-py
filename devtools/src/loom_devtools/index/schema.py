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

META_DDL: Final = f"CREATE TABLE {META_TABLE} (key TEXT PRIMARY KEY, value TEXT NOT NULL)"


class MetaKey(StrEnum):
    """The keys of the ``meta`` table."""

    LOOM_VERSION = "loom_version"
    SCHEMA_VERSION = "schema_version"
    CODEGRAPH_VERSION = "codegraph_version"
    BUILT_AT = "built_at"
