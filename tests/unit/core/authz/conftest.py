"""Authorization fixtures for nested elevation tests."""

from __future__ import annotations

import pytest

from tests.helpers.elevation import Product
from tests.unit.core.authz._elevation_doubles import WRITE


@pytest.fixture
def second_elevable_scope(elevation_product: Product) -> None:
    """Declare the second scope used by the nested frame scenarios."""
    elevation_product.elevations["second"] = WRITE
