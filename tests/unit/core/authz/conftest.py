"""Fixtures for authorization tests."""

from __future__ import annotations

import pytest

from loom.core.authz import CompositionRules, Permission
from loom.testing import make
from tests.helpers.elevation import Product
from tests.unit.core.authz._elevation_doubles import WRITE


@pytest.fixture
def second_elevable_scope(elevation_product: Product) -> None:
    """Declare the second scope used by the nested frame scenarios."""
    elevation_product.elevations["second"] = WRITE


@pytest.fixture
def composition_rules() -> CompositionRules:
    """Allow custom roles to add catalog, query and operation permissions."""
    return make(
        CompositionRules,
        custom_prefix="custom:",
        may_extend_base=True,
        non_extensible=frozenset({"platform"}),
        ceiling=frozenset(
            make(Permission, name=name) for name in ("catalog.read", "query.run", "etl.operate")
        ),
    )
