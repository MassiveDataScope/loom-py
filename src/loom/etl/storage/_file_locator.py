"""FileLocator — protocol and built-in implementation for file URI resolution.

Decouples logical file aliases (e.g. ``"events_raw"``) from physical storage
URIs and cloud credentials.  Backends receive an optional locator at
construction time; when present, ``FromFile.from_alias()`` / ``IntoFile.from_alias()``
specs are resolved through it at runtime.

Built-in implementation
-----------------------
* :class:`MappingFileLocator` — explicit ``alias → FileLocation`` mapping
  built from :attr:`~loom.etl.storage.StorageConfig.files`.

Usage
-----
File aliases are declared in the storage config::

    storage:
      files:
        - name: events_raw
          path:
            uri: s3://raw-bucket/events/
            storage_options:
              AWS_REGION: eu-west-1
        - name: exports_daily
          path:
            uri: s3://exports-bucket/daily/

And consumed in pipelines via :meth:`~loom.etl.declarative.source.FromFile.from_alias` and
:meth:`~loom.etl.declarative.target.IntoFile.from_alias`::

    events = FromFile.from_alias("events_raw", format=Format.CSV)
    target = IntoFile.from_alias("exports_daily", format=Format.PARQUET)

The runner resolves the alias to the physical URI at job startup —
the pipeline never hard-codes storage paths.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Protocol, runtime_checkable

from loom.core.config import ConfigError
from loom.core.errors import UnknownKey
from loom.etl.declarative._path_template import PathTemplate

if TYPE_CHECKING:
    from loom.etl.declarative.source import FileSourceSpec
    from loom.etl.declarative.target import FileSpec


@dataclass(frozen=True)
class FileLocation:
    """Physical storage address for one file route.

    Args:
        uri_template: Full URI or URI template.  Supports ``{field_name}``
            placeholders consistent with :class:`~loom.etl.declarative.source.FromFile` path
            templates.
        storage_options: Cloud credentials / connection settings passed
            verbatim to the underlying I/O layer.
    """

    uri_template: str
    storage_options: dict[str, str] = field(default_factory=dict)


@runtime_checkable
class FileLocator(Protocol):
    """Protocol for resolving a logical file alias to a physical
    :class:`FileLocation`.

    Implement this to support custom file routing strategies.

    Example::

        class MyFileLocator:
            def locate(self, name: str) -> FileLocation:
                return FileLocation(uri_template=f"s3://my-bucket/{name}/")
    """

    def locate(self, name: str) -> FileLocation:
        """Resolve *name* to its physical storage location.

        Args:
            name: Logical file alias declared via
                :meth:`~loom.etl.declarative.source.FromFile.from_alias` or
                :meth:`~loom.etl.declarative.target.IntoFile.from_alias`.

        Returns:
            :class:`FileLocation` with full URI template and credentials.

        Raises:
            UnknownKey: When *name* is not registered.
        """
        ...


class MappingFileLocator:
    """Resolve file aliases via an explicit ``alias → FileLocation`` mapping.

    Built automatically by
    :meth:`~loom.etl.storage.StorageConfig.to_file_locator` from the
    ``storage.files`` configuration block.

    Args:
        mapping: ``alias → FileLocation`` dict.

    Raises:
        UnknownKey: On :meth:`locate` when the alias is not in *mapping*.

    Example::

        locator = MappingFileLocator(
            mapping={
                "events_raw": FileLocation(
                    uri_template="s3://raw/events/",
                    storage_options={"AWS_REGION": "eu-west-1"},
                ),
                "exports_daily": FileLocation(
                    uri_template="s3://exports/daily/",
                ),
            }
        )
    """

    def __init__(self, mapping: dict[str, FileLocation]) -> None:
        self._mapping = mapping

    def locate(self, name: str) -> FileLocation:
        """Resolve *name* from the mapping.

        Args:
            name: Logical file alias.

        Returns:
            :class:`FileLocation` for the alias.

        Raises:
            UnknownKey: When *name* is not registered.  The error message
                lists available aliases to aid debugging.
        """
        location = self._mapping.get(name)
        if location is None:
            available = sorted(self._mapping)
            raise UnknownKey(
                f"No file route configured for alias {name!r}. "
                f"Available aliases: {available}. "
                "Define it under storage.files in your config YAML."
            )
        return location


class FileRoutes:
    """The physical URI of every file a step declares, literal or by alias.

    Args:
        locator: Resolves the aliases of ``storage.files``; ``None`` when no
            file route is configured.
    """

    def __init__(self, locator: FileLocator | None) -> None:
        self._locator = locator

    def uri(self, spec: FileSourceSpec | FileSpec, params_instance: Any) -> str:
        """The URI *spec* reads or writes in this run.

        An alias is looked up first and placeholders are resolved after, so a
        URI template in the config can name params of the run too.

        Args:
            spec:            File source or target a step declares.
            params_instance: Concrete params for the current run.

        Raises:
            ConfigError: When *spec* names an alias and no file route is configured.
            UnknownKey: When the alias is not registered.
            InvalidValue: When a placeholder cannot be resolved (see
                :meth:`~loom.etl.declarative._path_template.PathTemplate.resolve`).
        """
        path = spec.path
        if spec.is_alias:
            if self._locator is None:
                raise ConfigError(
                    f"{spec.ALIAS_CONSTRUCTOR}() requires storage.files to be configured. "
                    "Set storage.files in your config YAML."
                )
            path = self._locator.locate(path).uri_template
        return PathTemplate(path).resolve(params_instance)


__all__ = ["FileLocation", "FileLocator", "FileRoutes", "MappingFileLocator"]
