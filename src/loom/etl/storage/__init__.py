"""Storage config and where each table lives."""

from __future__ import annotations

from loom.etl.storage._catalogs import CatalogRef, Catalogs, UnplacedTableError
from loom.etl.storage._config import (
    STORAGE_KEYED_COLLECTIONS,
    CatalogConnection,
    FilePathConfig,
    FileRoute,
    MaintenanceConfig,
    MaintenanceVacuumConfig,
    MissingTablePolicy,
    StorageConfig,
    StorageDefaults,
    StorageEngine,
    StorageProfile,
    TablePathConfig,
    TableRoute,
    normalise_storage_section,
)
from loom.etl.storage._file_locator import FileLocation, FileLocator, MappingFileLocator
from loom.etl.storage._location import (
    CatalogLocation,
    DeltaWriteOptions,
    PathLocation,
    TableLocation,
)
from loom.etl.storage._locator import StorageLocator

__all__ = [
    "STORAGE_KEYED_COLLECTIONS",
    "normalise_storage_section",
    "FileLocation",
    "FileLocator",
    "MappingFileLocator",
    "StorageEngine",
    "StorageConfig",
    "StorageDefaults",
    "StorageProfile",
    "CatalogConnection",
    "TablePathConfig",
    "TableRoute",
    "FilePathConfig",
    "FileRoute",
    "MissingTablePolicy",
    "MaintenanceConfig",
    "MaintenanceVacuumConfig",
    "TableLocation",
    "CatalogLocation",
    "PathLocation",
    "DeltaWriteOptions",
    "StorageLocator",
    "Catalogs",
    "CatalogRef",
    "UnplacedTableError",
]
