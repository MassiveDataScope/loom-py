from __future__ import annotations

from collections.abc import Sequence
from importlib.metadata import EntryPoint
from pathlib import Path

import pytest
import yaml

from loom.composition import Project
from loom.core.config.entry_points import EntryPointGroup
from loom.core.discovery.scanner import PackageScanner
from loom.core.plugins.entrypoints import InstalledEntryPoints
from tests.helpers.deploy_checks import APP_WITH_AN_UNKNOWN_GROUP
from tests.helpers.package_writer import GroupsConfigWriter, PackageWriter, ScannerFactory


@pytest.fixture
def write_groups_config(tmp_path: Path) -> GroupsConfigWriter:
    """Write the configuration of an application that declares the given entry-point groups."""

    def write(entry_points: Sequence[object], *, silenced: Sequence[str] = ()) -> str:
        document = {
            "app": {**APP_WITH_AN_UNKNOWN_GROUP, "entry_points": list(entry_points)},
            "checks": {"silenced": list(silenced)},
        }
        config = tmp_path / "app.yaml"
        config.write_text(yaml.safe_dump(document), encoding="utf-8")
        return str(config)

    return write


@pytest.fixture
def unknown_group_config(write_groups_config: GroupsConfigWriter) -> str:
    """The configuration of an application whose one required group nothing provides."""
    return write_groups_config(APP_WITH_AN_UNKNOWN_GROUP["entry_points"])


@pytest.fixture
def build_scanner() -> ScannerFactory:
    """Build a scanner whose installed entry points are exactly the ones given, none by default."""

    def build(
        *packages: str,
        groups: Sequence[EntryPointGroup] = (),
        entries: Sequence[EntryPoint] = (),
    ) -> PackageScanner:
        return PackageScanner(
            packages, entry_points=groups, installed=InstalledEntryPoints(entries)
        )

    return build


@pytest.fixture
def rest_scan_project(
    request: pytest.FixtureRequest,
    write_package: PackageWriter,
    tmp_path: Path,
    installed: InstalledEntryPoints,
) -> Project:
    """Scan a package with a use case and, by default, a REST interface."""
    source = """
from loom.core.use_case.use_case import UseCase


class Ping(UseCase[object, str]):
    async def execute(self) -> str:
        return "pong"
"""
    if getattr(request, "param", True):
        source += """
from loom.rest.model import RestInterface, RestRoute
from loom.testing import make
from tests.unit.core.discovery.test_rest_components import RouteOnly


class PingInterface(RestInterface[str]):
    prefix = "/ping"
    routes = (
        make(RestRoute, use_case=RouteOnly, method="GET", path="/"),
        make(RestRoute, use_case=RouteOnly, method="POST", path="/"),
    )
"""
    write_package("rest_scan", {"routes.py": source})
    config = tmp_path / "app.yaml"
    config.write_text("app:\n  name: rest-scan\n  packages: [rest_scan]\n", encoding="utf-8")
    return Project.load(str(config), environment="test", installed=installed)
