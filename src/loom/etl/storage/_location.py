"""Where one Delta table lives: a catalog name or a path, with what reads and writes it.

Cloud URI formats accepted by delta-rs: local ``/data/delta/``, ``s3://``,
``gs://`` and ``abfss://``; ``uc://catalog.schema.table`` names a Unity
Catalog table delta-rs resolves through the workspace. See
https://delta-io.github.io/delta-rs/api/delta_writer/ for the
``storage_options`` keys of each cloud provider.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Final, cast

from loom.core.model.redaction import RedactedMap, reveal_for_driver
from loom.etl._uri import join_uri
from loom.etl.declarative.expr._refs import TableRef

if TYPE_CHECKING:
    from deltalake import CommitProperties, WriterProperties

UNITY_CATALOG_SCHEME: Final = "uc://"
"""Scheme of a delta-rs URI that names a Unity Catalog table."""


@dataclass(frozen=True, slots=True)
class DeltaWriteOptions:
    """How delta-rs writes and commits to one table; every write takes all of it.

    Loom passes each mapping verbatim to delta-rs and does not check its keys
    here. Each mapping is stored as a read-only copy all the way down: nested
    mappings become read-only and nested lists become tuples; delta-rs gets
    plain dicts and lists back.

    Args:
        writer: Parquet writer settings, ``WriterProperties(**writer)``.
        commit: Commit metadata, ``CommitProperties(**commit)``.
        table_properties: Delta table properties written to the transaction log.
        target_file_size: Target output file size in bytes; ``None`` lets delta-rs choose.
    """

    writer: Mapping[str, Any] = field(default_factory=dict)
    commit: Mapping[str, Any] = field(default_factory=dict)
    table_properties: Mapping[str, str | None] = field(default_factory=dict)
    target_file_size: int | None = None

    @staticmethod
    def _freeze(value: Any) -> Any:
        """Copy mappings as read-only mappings and sequences as tuples, recursively."""
        if isinstance(value, Mapping):
            return MappingProxyType(
                {key: DeltaWriteOptions._freeze(item) for key, item in value.items()}
            )
        if isinstance(value, list | tuple):
            return tuple(DeltaWriteOptions._freeze(item) for item in value)
        return value

    @staticmethod
    def _plain_copy(value: Any) -> Any:
        """Copy frozen mappings and tuples as dicts and lists for delta-rs."""
        if isinstance(value, Mapping):
            return {key: DeltaWriteOptions._plain_copy(item) for key, item in value.items()}
        if isinstance(value, tuple):
            return [DeltaWriteOptions._plain_copy(item) for item in value]
        return value

    def __post_init__(self) -> None:
        for name in ("writer", "commit", "table_properties"):
            object.__setattr__(self, name, self._freeze(getattr(self, name)))

    def writer_properties(self) -> WriterProperties | None:
        """The delta-rs writer properties, ``None`` when no writer setting is declared."""
        from deltalake import WriterProperties

        return WriterProperties(**self._plain_copy(self.writer)) if self.writer else None

    def commit_properties(self) -> CommitProperties | None:
        """The delta-rs commit properties, ``None`` when no commit setting is declared."""
        from deltalake import CommitProperties

        return CommitProperties(**self._plain_copy(self.commit)) if self.commit else None

    def delta_rs_kwargs(self) -> dict[str, Any]:
        """The keyword arguments a delta-rs ``write_deltalake`` call takes from these options."""
        return {
            "writer_properties": self.writer_properties(),
            "commit_properties": self.commit_properties(),
            "configuration": self._plain_copy(self.table_properties) or None,
            "target_file_size": self.target_file_size,
        }


@dataclass(frozen=True, slots=True)
class CatalogLocation:
    """A table a Spark session resolves by its catalog name.

    Args:
        name: The catalog name, ``catalog.schema.table`` or a name the session qualifies.
    """

    name: str


@dataclass(frozen=True, slots=True)
class PathLocation:
    """A table delta-rs or Spark opens at a URI.

    Args:
        uri: Full URI of the table.
        storage_options: Object-store credentials; secret-named values are masked in ``repr``.
        write_options: How delta-rs writes and commits to the table.
    """

    uri: str
    storage_options: RedactedMap = field(default_factory=RedactedMap.empty)
    write_options: DeltaWriteOptions = field(default_factory=DeltaWriteOptions)

    @property
    def is_unity_catalog(self) -> bool:
        """Whether the URI names a Unity Catalog table instead of a storage path."""
        return self.uri.lower().startswith(UNITY_CATALOG_SCHEME)

    def driver_storage_options(self) -> dict[str, str] | None:
        """The storage options revealed for delta-rs; ``None`` when there are none."""
        revealed = cast("dict[str, str]", reveal_for_driver(self.storage_options))
        return revealed or None

    def child(self, ref: TableRef) -> PathLocation:
        """The location of table *ref* under this one: ``raw.orders`` is ``<uri>/raw/orders``."""
        return replace(self, uri=join_uri(self.uri, *ref.ref.split(".")))


TableLocation = CatalogLocation | PathLocation
"""Where one table lives: by catalog name or at a path."""


__all__ = [
    "UNITY_CATALOG_SCHEME",
    "CatalogLocation",
    "DeltaWriteOptions",
    "PathLocation",
    "TableLocation",
]
