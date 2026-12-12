"""Discovered installers register DI bindings before verification.

A use case whose constructor needs a port no repository provides (a clock, an
identity verifier, a bridge between bounded contexts) starts only when a
module binds that port; without the module, startup fails.
"""

from __future__ import annotations

from importlib.metadata import EntryPoint
from pathlib import Path

import pytest
import yaml
from fastapi.testclient import TestClient

from loom.core.bootstrap import BootstrapError
from loom.core.di.container import LoomContainer, ResolutionError
from loom.core.di.installer import Installer
from loom.core.di.scope import Scope
from loom.core.discovery.scanner import PackageScanner
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.http.fastapi.app import create_app, describe_fastapi_app
from tests.helpers.composition import SQLITE_STORE
from tests.helpers.deploy_checks import APP_WITH_AN_UNKNOWN_GROUP
from tests.helpers.package_writer import PackageWriter
from tests.unit.http.fastapi.doubles import Clock, FixedClock


def _bind_clock_instance(container: LoomContainer) -> None:
    container.register(Clock, lambda: FixedClock(), scope=Scope.APPLICATION)


def _bind_clock_class(container: LoomContainer) -> None:
    container.register(Clock, FixedClock)


class TestCreateAppInstallers:
    @pytest.mark.parametrize("binding", [_bind_clock_instance, _bind_clock_class])
    def test_an_installer_binding_reaches_the_use_case(
        self, clock_app_config: str, binding, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        class ClockInstaller(Installer):
            def install(self, container: LoomContainer) -> None:
                binding(container)

        original = PackageScanner.discover
        monkeypatch.setattr(
            PackageScanner,
            "discover",
            lambda self, **kwargs: original(self, **kwargs).with_changes(
                installers=(ClockInstaller,)
            ),
        )
        app = create_app(clock_app_config)

        with TestClient(app) as client:
            response = client.get("/now/")

        assert response.status_code == 200, response.text
        assert response.json() == "2026-01-01T00:00:00Z"

    def test_installers_run_in_the_given_order(
        self, clock_app_config: str, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        calls: list[str] = []

        class First(Installer):
            def install(self, container: LoomContainer) -> None:
                calls.append("first")
                _bind_clock_instance(container)

        class Second(Installer):
            def install(self, container: LoomContainer) -> None:
                calls.append("second")

        original = PackageScanner.discover
        monkeypatch.setattr(
            PackageScanner,
            "discover",
            lambda self, **kwargs: original(self, **kwargs).with_changes(
                installers=(First, Second)
            ),
        )
        create_app(clock_app_config)

        assert calls == ["first", "second"]

    def test_startup_fails_without_an_installer(self, clock_app_config: str) -> None:
        with pytest.raises(BootstrapError, match=r"NowUseCase -> clock: .*Clock") as caught:
            create_app(clock_app_config)

        assert isinstance(caught.value.__cause__, ResolutionError)


_PING_USE_CASE = """
from loom.core.use_case.use_case import UseCase


class Ping(UseCase[object, str]):
    async def execute(self) -> str:
        return "pong"
"""


class TestCreateAppInstalled:
    def test_discovers_the_use_cases_of_the_groups_installed_it_is_given(
        self, tmp_path: Path, write_package: PackageWriter, installed: InstalledEntryPoints
    ) -> None:
        write_package("acme_unknown_plugin", {"ping.py": _PING_USE_CASE})
        config = tmp_path / "app.yaml"
        config.write_text(
            yaml.safe_dump(
                {
                    "app": APP_WITH_AN_UNKNOWN_GROUP,
                    "stores": {
                        "default": dict(SQLITE_STORE),
                        "settings": {"cursors": {"signing": "ephemeral"}},
                    },
                }
            ),
            encoding="utf-8",
        )
        plugin = EntryPoint("acme_unknown_plugin", "acme_unknown_plugin", "acme.unknown")

        app = create_app(str(config), environment="test", installed=installed.with_entries(plugin))

        assert describe_fastapi_app(app)["app"]["name"] == "acme"
