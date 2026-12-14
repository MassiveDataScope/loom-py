"""Index files for tests: just the ``meta`` table, built for a given loom-kernel version."""

from __future__ import annotations

import sqlite3
from contextlib import closing
from pathlib import Path

from loom_devtools.index.schema import META_DDL, META_TABLE, SCHEMA_VERSION, MetaKey


def write_meta_only_index(path: Path, loom_version: str) -> Path:
    """Write at *path* an index holding only ``meta``, built for *loom_version*."""
    path.parent.mkdir(parents=True, exist_ok=True)
    meta = {MetaKey.LOOM_VERSION: loom_version, MetaKey.SCHEMA_VERSION: str(SCHEMA_VERSION)}
    with closing(sqlite3.connect(path)) as connection, connection:
        connection.execute(META_DDL)
        connection.executemany(f"INSERT INTO {META_TABLE} VALUES (?, ?)", meta.items())
    return path
