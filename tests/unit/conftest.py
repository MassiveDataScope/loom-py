"""Fixtures shared by unit tests across packages."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import TYPE_CHECKING, Unpack

import pytest

from loom.core.checks import UNSCOPED, CheckRun, CheckScope, DeployReport
from loom.core.config import ConfigContext
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.testing import make
from tests.helpers.deploy_checks import EMPTY_SCAN, DeployReportFactory, DeployRunOverrides

if TYPE_CHECKING:
    from tests.helpers.elevation import Product


@pytest.fixture
def deploy_report(installed: InstalledEntryPoints) -> DeployReportFactory:
    """Run the installed checks by default, with overrides for the inputs under test."""

    def run(
        config: ConfigContext,
        *,
        scope: CheckScope = UNSCOPED,
        **overrides: Unpack[DeployRunOverrides],
    ) -> DeployReport:
        inputs = {
            "installed": installed,
            "scan": EMPTY_SCAN,
            **overrides,
        }
        return make(CheckRun, config=config, **inputs).run(scope)

    return run


@pytest.fixture
def auth_canary() -> str:
    """Return a literal that must stay inside the written auth configuration."""
    return "manifest-auth-canary-6bdc290e4f1c"


@pytest.fixture
def config_document(request: pytest.FixtureRequest, tmp_path: Path) -> Path:
    config = tmp_path / "input.yaml"
    config.write_bytes(request.param)
    return config


@pytest.fixture(params=("file", "parent"), ids=("unreadable-file", "unsearchable-parent"))
def unreadable_config(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[Path]:
    parent = tmp_path / "permissioncanary"
    parent.mkdir()
    config = parent / "input.yaml"
    config.touch()
    locked = {"file": config, "parent": parent}[request.param]
    original_mode = locked.stat().st_mode
    locked.chmod(0)
    try:
        yield config
    finally:
        locked.chmod(original_mode)


@pytest.fixture
def elevation_product() -> Iterator[Product]:
    """Register the permissions mapped by the unit elevation scenarios."""
    from loom.core.authz.product import clear_authz_product, register_authz_product
    from tests.helpers.elevation import Product
    from tests.unit.core.authz._elevation_doubles import CATALOG, WRITE

    product = make(Product, catalog=CATALOG, elevations={"editor": WRITE}, delegate=WRITE)
    register_authz_product(product)
    try:
        yield product
    finally:
        clear_authz_product()
