"""Where one Delta table lives: a catalog name or a path, with what reads and writes it.

Cloud URI formats accepted by delta-rs: local ``/data/delta/``, ``s3://``,
``gs://`` and ``abfss://``; ``uc://catalog.schema.table`` names a Unity
Catalog table delta-rs resolves through the workspace. See
https://delta-io.github.io/delta-rs/api/delta_writer/ for the
``storage_options`` keys of each cloud provider.
"""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from typing import Any, Final

from deltalake import CommitProperties, WriterProperties

from loom.etl.declarative.expr._refs import TableRef

UNITY_CATALOG_SCHEME: Final = "uc://"
"""Scheme of a delta-rs URI that names a Unity Catalog table."""

_SECRET_KEY_FRAGMENTS: Final = ("secret", "password", "token", "key", "credential")


@dataclass(frozen=True, slots=True)
class DeltaWriteOptions:
    """How delta-rs writes and commits to one table; every write takes all of it.

    Loom passes each mapping verbatim to delta-rs and does not check its keys here.

    Args:
        writer: Parquet writer settings, ``WriterProperties(**writer)``.
        commit: Commit metadata, ``CommitProperties(**commit)``.
        table_properties: Delta table properties written to the transaction log.
        target_file_size: Target output file size in bytes; ``None`` lets delta-rs choose.
    """

    writer: dict[str, Any] = field(default_factory=dict)
    commit: dict[str, Any] = field(default_factory=dict)
    table_properties: dict[str, str | None] = field(default_factory=dict)
    target_file_size: int | None = None

    def writer_properties(self) -> WriterProperties | None:
        """The delta-rs writer properties, ``None`` when no writer setting is declared."""
        return WriterProperties(**self.writer) if self.writer else None

    def commit_properties(self) -> CommitProperties | None:
        """The delta-rs commit properties, ``None`` when no commit setting is declared."""
        return CommitProperties(**self.commit) if self.commit else None


@dataclass(frozen=True, slots=True)
class CatalogLocation:
    """A table a catalog resolves by name.

    Args:
        name: Fully qualified catalog name, ``catalog.schema.table``.
        storage_options: Revealed credentials of the catalog; masked in ``repr``.
    """

    name: str
    storage_options: dict[str, str] = field(default_factory=dict)

    def __repr__(self) -> str:
        masked = _masked(self.storage_options)
        return f"CatalogLocation(name={self.name!r}, storage_options={masked!r})"


@dataclass(frozen=True, slots=True)
class PathLocation:
    """A table delta-rs or Spark opens at a URI.

    Args:
        uri: Full URI of the table.
        storage_options: Revealed object-store credentials; masked in ``repr``.
        write_options: How delta-rs writes and commits to the table.
    """

    uri: str
    storage_options: dict[str, str] = field(default_factory=dict)
    write_options: DeltaWriteOptions = field(default_factory=DeltaWriteOptions)

    def __repr__(self) -> str:
        masked = _masked(self.storage_options)
        return (
            f"PathLocation(uri={self.uri!r}, storage_options={masked!r}, "
            f"write_options={self.write_options!r})"
        )

    @property
    def is_unity_catalog(self) -> bool:
        """Whether the URI names a Unity Catalog table instead of a storage path."""
        return self.uri.lower().startswith(UNITY_CATALOG_SCHEME)

    def child(self, ref: TableRef) -> PathLocation:
        """The location of table *ref* under this one: ``raw.orders`` is ``<uri>/raw/orders``."""
        return replace(self, uri=f"{self.uri.rstrip('/')}/{'/'.join(ref.ref.split('.'))}")


TableLocation = CatalogLocation | PathLocation
"""Where one table lives: by catalog name or at a path."""


def _masked(options: dict[str, str]) -> dict[str, str]:
    """*options* with every credential-bearing value replaced by ``"***"``."""
    return {key: "***" if _is_secret_key(key) else value for key, value in options.items()}


def _is_secret_key(key: str) -> bool:
    lowered = key.lower()
    return "endpoint" not in lowered and any(part in lowered for part in _SECRET_KEY_FRAGMENTS)


__all__ = [
    "UNITY_CATALOG_SCHEME",
    "CatalogLocation",
    "DeltaWriteOptions",
    "PathLocation",
    "TableLocation",
]
