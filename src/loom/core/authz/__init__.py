"""Role-based authorization primitives, free of any product vocabulary.

A product declares its permissions and roles in code, stores grants (who
holds which role on which scope) wherever it likes, and asks
:class:`SubjectGrants` for decisions. Scopes are paths whose meaning the
product chooses. A grant on a scope reaches everything below it.
:class:`ElevationFrame` owns write-scope elevation for the current execution.
"""

from loom.core.authz._decide import Decision, GrantCheck, SubjectGrants
from loom.core.authz._grants import Grant, GrantSource, InMemoryGrantSource
from loom.core.authz._roles import (
    CompositionRules,
    Permission,
    Role,
    RoleCatalog,
    RoleSpec,
    UnknownPermissionError,
    UnknownRoleError,
)
from loom.core.authz._scope import Scope
from loom.core.authz.elevation import ElevationFrame
from loom.core.authz.product import AuthzProduct, load_authz_product

__all__ = [
    "AuthzProduct",
    "CompositionRules",
    "Decision",
    "ElevationFrame",
    "Grant",
    "GrantCheck",
    "GrantSource",
    "InMemoryGrantSource",
    "Permission",
    "Role",
    "RoleCatalog",
    "RoleSpec",
    "Scope",
    "SubjectGrants",
    "UnknownPermissionError",
    "UnknownRoleError",
    "load_authz_product",
]
