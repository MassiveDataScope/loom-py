"""Row-level security support for the SQLAlchemy backend.

The product declares its database users, names and schema here; loom installs
a static guard and configures it from that declaration as bound data, or, on a
store without a guard, creates the declared roles and the empty schema. It
never names anything itself.
"""

from __future__ import annotations

from loom.core.authz.elevation import ReadOnlyElevation
from loom.core.schema_names import SchemaNames
from loom.stores.sqlalchemy.rls.bootstrap import (
    MIN_SERVER_VERSION_NUM,
    GuardBootstrap,
)
from loom.stores.sqlalchemy.rls.config import (
    BootstrapConfig,
    DatabaseRoles,
    DatabaseUser,
)
from loom.stores.sqlalchemy.rls.elevate import SQLAlchemyStoreElevation
from loom.stores.sqlalchemy.rls.findings import Finding
from loom.stores.sqlalchemy.rls.partitions import PartitionRun
from loom.stores.sqlalchemy.rls.provider import DeferredScopedSettings, install_pool_reset
from loom.stores.sqlalchemy.rls.schema_bootstrap import SchemaBootstrap
from loom.stores.sqlalchemy.rls.sources import register_scope_source
from loom.stores.sqlalchemy.rls.verify import Report

__all__ = [
    "PartitionRun",
    "MIN_SERVER_VERSION_NUM",
    "BootstrapConfig",
    "Finding",
    "GuardBootstrap",
    "Report",
    "SchemaBootstrap",
    "DatabaseRoles",
    "DatabaseUser",
    "DeferredScopedSettings",
    "ReadOnlyElevation",
    "SQLAlchemyStoreElevation",
    "SchemaNames",
    "install_pool_reset",
    "register_scope_source",
]
