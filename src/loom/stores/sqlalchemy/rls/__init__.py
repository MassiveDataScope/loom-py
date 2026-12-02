"""Row-level security support for the SQLAlchemy backend.

The product declares its database users, names and schema here; loom installs
a static guard and configures it from that declaration as bound data, and
never names anything itself.
"""

from __future__ import annotations

from loom.core.authz.elevation import ReadOnlyElevation
from loom.core.schema_names import SchemaNames
from loom.core.stores.elevation import validate_elevations
from loom.stores.sqlalchemy.rls.bootstrap import (
    MIN_SERVER_VERSION_NUM,
    apply_bootstrap,
)
from loom.stores.sqlalchemy.rls.config import (
    BootstrapConfig,
    DatabaseRoles,
    DatabaseUser,
)
from loom.stores.sqlalchemy.rls.elevate import SQLAlchemyStoreElevation, elevate
from loom.stores.sqlalchemy.rls.findings import Finding
from loom.stores.sqlalchemy.rls.partitions import (
    detach_range_partitions,
    ensure_range_partitions,
)
from loom.stores.sqlalchemy.rls.provider import DeferredScopedSettings, install_pool_reset
from loom.stores.sqlalchemy.rls.sources import register_scope_source
from loom.stores.sqlalchemy.rls.verify import Report, verify

__all__ = [
    "MIN_SERVER_VERSION_NUM",
    "BootstrapConfig",
    "Finding",
    "Report",
    "DatabaseRoles",
    "DatabaseUser",
    "DeferredScopedSettings",
    "ReadOnlyElevation",
    "SQLAlchemyStoreElevation",
    "SchemaNames",
    "apply_bootstrap",
    "detach_range_partitions",
    "elevate",
    "ensure_range_partitions",
    "install_pool_reset",
    "register_scope_source",
    "validate_elevations",
    "verify",
]
