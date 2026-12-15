"""Build hooks of loom-devtools: loom-kernel pinned to the same version, and its index.

A distribution built from the sdist reads its version and dependencies from the
sdist's PKG-INFO, so neither git nor ``LoomPinHook`` runs there: the pin and
the version travel inside the sdist.
"""

from __future__ import annotations

import importlib.util
import sqlite3
from contextlib import closing
from pathlib import Path
from types import ModuleType
from typing import Any, Final

from hatchling.builders.hooks.plugin.interface import BuildHookInterface
from hatchling.metadata.plugin.interface import MetadataHookInterface

INDEX: Final = Path("src/loom_devtools/data/loom-index.db")
SCHEMA: Final = Path("src/loom_devtools/index/schema.py")
RUNTIME_DEPENDENCIES: Final = (
    "mcp>=2.3,<3",
    "pydantic>=2",
    "packaging",
    "anyio>=4.9,<5",
    "msgspec>=0.18,<1.0",
)


class IndexArtifactError(Exception):
    """The index a distribution must ship is missing or belongs to another version."""


class LoomPinHook(MetadataHookInterface):
    """Make loom-devtools depend on ``loom-kernel[cli]`` of exactly its own version."""

    def update(self, metadata: dict[str, Any]) -> None:
        """Set the dependencies, pinning loom-kernel to the version being built."""
        metadata["dependencies"] = [
            f"loom-kernel[cli]=={metadata['version']}",
            *RUNTIME_DEPENDENCIES,
        ]


class IndexArtifactHook(BuildHookInterface):  # type: ignore[type-arg]
    """Refuse to build a distribution without the index of the version being built.

    An editable install is exempt: it is how the index gets built in the first place.
    """

    def initialize(self, version: str, build_data: dict[str, Any]) -> None:
        """Check the index before the build; *version* is the target's, not the project's."""
        if version == "editable":
            return
        index = Path(self.root) / INDEX
        if not index.is_file():
            raise IndexArtifactError(
                f"no index at {index}: build it for loom-kernel {self.metadata.version} first"
            )
        built_for = self._loom_version_of(index)
        if built_for is None:
            raise IndexArtifactError(f"the index at {index} has no meta.loom_version")
        if built_for != self.metadata.version:
            raise IndexArtifactError(
                f"the index at {index} was built for loom-kernel {built_for}, "
                f"not for {self.metadata.version}"
            )

    def _loom_version_of(self, index: Path) -> str | None:
        schema = self._schema()
        query = f"SELECT value FROM {schema.META_TABLE} WHERE key = ?"
        try:
            with closing(
                sqlite3.connect(f"{index.resolve().as_uri()}?mode=ro", uri=True)
            ) as connection:
                row = connection.execute(query, (schema.MetaKey.LOOM_VERSION,)).fetchone()
        except sqlite3.DatabaseError as error:
            raise IndexArtifactError(
                f"the file at {index} is not a loom-devtools index: {error}"
            ) from error
        return None if row is None else str(row[0])

    def _schema(self) -> ModuleType:
        """Load the index schema by path: the build environment has no loom_devtools."""
        spec = importlib.util.spec_from_file_location(
            "loom_devtools_index_schema", Path(self.root) / SCHEMA
        )
        if spec is None or spec.loader is None:
            raise IndexArtifactError(f"cannot load the index schema from {self.root}/{SCHEMA}")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module
