from __future__ import annotations

from collections.abc import Iterator

import pytest

from loom.core.authz import Decision, Grant, Permission, Role, RoleCatalog, Scope
from loom.core.authz.elevation import ElevationFrame
from loom.core.authz.product import clear_authz_product, load_authz_product, register_authz_product
from loom.core.config import ConfigError
from loom.core.errors import InvalidUse
from loom.stores.sqlalchemy.rls import elevate
from loom.testing import make
from tests.helpers.elevation import MANAGE, Product
from tests.unit.core.authz._elevation_doubles import FakeSink

WRITE = Permission("rows.write")
CATALOG = RoleCatalog((WRITE, MANAGE), (Role("editor", (WRITE,)), Role("admin", (WRITE, MANAGE))))
BOUNDARY = Scope.from_segments("b1")

ADMIN_DECISION = make(Decision, is_allowed=True, grant=make(Grant, role="admin", scope=BOUNDARY))
EDITOR_DECISION = make(Decision, is_allowed=True, grant=make(Grant, role="editor", scope=BOUNDARY))


@pytest.fixture(autouse=True)
def _no_product() -> Iterator[None]:
    clear_authz_product()
    yield
    clear_authz_product()


class TestElevate:
    def test_no_product_is_registered_by_default(self) -> None:
        assert load_authz_product() is None

    def test_a_registered_product_is_what_the_loader_returns(self) -> None:
        product = Product(CATALOG)
        register_authz_product(product)

        assert load_authz_product() is product

    async def test_elevate_without_a_product_is_a_configuration_error(self) -> None:
        async with ElevationFrame.open(owns_transaction=True, sink=make(FakeSink)):
            with pytest.raises(ConfigError, match="loom.authz"):
                await elevate("editor", ADMIN_DECISION, at=BOUNDARY)

    async def test_elevate_refuses_a_scope_the_product_did_not_map(self) -> None:
        register_authz_product(Product(CATALOG))
        async with ElevationFrame.open(owns_transaction=True, sink=make(FakeSink)):
            with pytest.raises(ConfigError, match="holder"):
                await elevate("holder", ADMIN_DECISION, at=BOUNDARY)

    async def test_elevate_requires_the_mapped_permission_on_the_grant_role(self) -> None:
        register_authz_product(Product(CATALOG))
        async with ElevationFrame.open(owns_transaction=True, sink=make(FakeSink)):
            with pytest.raises(PermissionError, match="editor"):
                await elevate("editor", EDITOR_DECISION, at=BOUNDARY)
            await elevate("editor", ADMIN_DECISION, at=BOUNDARY)
            assert ElevationFrame.active_scopes() == frozenset({"editor"})

    async def test_elevate_outside_an_execution_is_a_programming_error(self) -> None:
        register_authz_product(Product(CATALOG))
        with pytest.raises(InvalidUse, match="frame") as refusal:
            await elevate("editor", ADMIN_DECISION, at=BOUNDARY)
        assert type(refusal.value) is InvalidUse

    async def test_an_explicit_catalog_overrides_the_product_catalog(self) -> None:
        register_authz_product(Product(CATALOG))
        narrower = RoleCatalog((WRITE, MANAGE), (Role("admin", (WRITE,)),))
        async with ElevationFrame.open(owns_transaction=True, sink=make(FakeSink)):
            with pytest.raises(PermissionError):
                await elevate("editor", ADMIN_DECISION, at=BOUNDARY, catalog=narrower)
