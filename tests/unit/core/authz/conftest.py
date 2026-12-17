"""Fixtures for authorization tests."""

from __future__ import annotations

import pytest

from loom.core.authz import CompositionRules, ElevableScope, Permission, Role, RoleCatalog
from loom.testing import make
from tests.helpers.elevation import MANAGE, EditorPolicy
from tests.unit.core.authz._elevation_doubles import WRITE


@pytest.fixture
def second_elevable_scope(elevation_policy: EditorPolicy) -> ElevableScope:
    """Declare the second scope used by the nested frame scenarios."""
    return make(
        ElevableScope,
        scope="second",
        policy=make(EditorPolicy, catalog=elevation_policy.catalog, elevations={"second": WRITE}),
    )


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
def product_with_admin() -> EditorPolicy:
    """Map editor elevation to a permission held by the admin role alone."""
    catalog = RoleCatalog(
        (WRITE, MANAGE),
        (
            make(Role, name="editor", permissions=(WRITE,)),
            make(Role, name="admin", permissions=(WRITE, MANAGE)),
        ),
    )
    return make(EditorPolicy, catalog=catalog)
