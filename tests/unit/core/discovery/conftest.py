from __future__ import annotations

import importlib
from pathlib import Path

import pytest

from loom.composition import Project
from loom.core.plugins.entrypoints import InstalledEntryPoints
from tests.helpers.package_writer import DistributionWriter, PackageWriter


@pytest.fixture
def install_distribution(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> DistributionWriter:
    """Install a ``.dist-info`` whose entry points name modules of ``write_package``."""

    monkeypatch.syspath_prepend(str(tmp_path))

    def install(name: str, groups: dict[str, list[str]]) -> Path:
        dist_info = tmp_path / f"{name.replace('-', '_')}-0.1.0.dist-info"
        dist_info.mkdir()
        (dist_info / "METADATA").write_text(
            f"Metadata-Version: 2.1\nName: {name}\nVersion: 0.1.0\n"
        )
        sections = (
            f"[{group}]\n" + "".join(f"{module} = {module}\n" for module in modules)
            for group, modules in groups.items()
        )
        (dist_info / "entry_points.txt").write_text("\n".join(sections))
        importlib.invalidate_caches()
        return dist_info

    return install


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
