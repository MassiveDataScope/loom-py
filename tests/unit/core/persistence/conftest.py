"""Fixtures for elevation across compiled stores."""

from collections.abc import Iterator

import pytest

from loom.core.authz import Role, RoleCatalog
from loom.core.authz.product import clear_authz_product
from loom.core.model.privilege import READ_WRITE
from loom.core.model.scoped import ScopeColumn, ScopedTable, ScopedTables
from loom.testing import make
from tests.helpers.elevation import MANAGE, Product


@pytest.fixture
def elevation_tables() -> dict[str, ScopedTables]:
    """Build the declarations used by the elevation checks."""
    holder = make(ScopeColumn, scope="holder", column="owner_id", on="both", elevable=False)
    editor_scope = "editor"
    reviewer_scope = "reviewer"
    reach = "write"
    editor = make(ScopeColumn, scope=editor_scope, column=editor_scope, on=reach, elevable=True)
    viewer = make(ScopeColumn, scope=editor_scope, column=editor_scope, on=reach, elevable=False)
    reviewer = make(
        ScopeColumn, scope=reviewer_scope, column=reviewer_scope, on=reach, elevable=True
    )
    return {
        name: make(
            ScopedTables,
            tables=(
                make(ScopedTable, schema=None, name="rows", scopes=scopes, privileges=READ_WRITE),
            ),
        )
        for name, scopes in (
            ("boundary", (holder,)),
            (editor_scope, (holder, editor)),
            ("viewer", (holder, viewer)),
            (reviewer_scope, (holder, reviewer)),
        )
    }


@pytest.fixture
def elevation_product() -> Product:
    """Declare the permission that can elevate the editor scope."""
    catalog = RoleCatalog((MANAGE,), (make(Role, name="admin", permissions=frozenset({MANAGE})),))
    return make(Product, catalog=catalog)


@pytest.fixture
def no_elevation_product() -> Iterator[None]:
    """Isolate tests that consult the registered product."""
    clear_authz_product()
    yield
    clear_authz_product()
