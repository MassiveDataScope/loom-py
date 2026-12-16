"""Fixtures for authorization tests."""

from __future__ import annotations

from collections.abc import Iterator

import pytest

from loom.core.authz import CompositionRules, Permission
from loom.core.authz.product import clear_authz_product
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


@pytest.fixture
def no_authz_product() -> Iterator[None]:
    """Isolate cases that control authorization product registration."""
    clear_authz_product()
    yield
    clear_authz_product()
