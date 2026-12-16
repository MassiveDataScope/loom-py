"""The product's authorization declaration, published through the ``loom.authz`` entry point."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Protocol, runtime_checkable

from loom.core.authz._roles import Permission, RoleCatalog

AUTHZ_ENTRY_POINT_GROUP = "loom.authz"


@runtime_checkable
class AuthzProduct(Protocol):
    """What loom needs from a product to decide, delegate and elevate."""

    @property
    def catalog(self) -> RoleCatalog: ...

    @property
    def delegate(self) -> Permission: ...

    @property
    def elevations(self) -> Mapping[str, Permission]: ...
