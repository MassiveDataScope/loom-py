"""Discovered installers register DI bindings before verification.

A use case whose constructor needs a port no repository provides (a clock, an
identity verifier, a bridge between bounded contexts) starts only when a
module binds that port; without the module, startup fails.
"""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from loom.core.bootstrap import BootstrapError
from loom.core.config.errors import ConfigError
from loom.core.di.container import LoomContainer, ResolutionError
from loom.core.di.installer import Installer
from loom.core.di.scope import Scope
from loom.core.discovery.scanner import PackageScanner
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.http.fastapi.app import create_app
from tests.helpers.composition import ProjectFactory
from tests.unit.http.fastapi.doubles import Clock, FixedClock


class ClockInstanceInstaller(Installer):
    def install(self, container: LoomContainer) -> None:
        container.register(Clock, lambda: FixedClock(), scope=Scope.APPLICATION)


class ClockClassInstaller(Installer):
    def install(self, container: LoomContainer) -> None:
        container.register(Clock, FixedClock)


class TestCreateAppInstallers:
    @pytest.mark.parametrize("installer", [ClockInstanceInstaller, ClockClassInstaller])
    def test_an_installer_binding_reaches_the_use_case(
        self, clock_app_config: str, installer: type[Installer], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        original = PackageScanner.discover
        monkeypatch.setattr(
            PackageScanner,
            "discover",
            lambda self, **kwargs: original(self, **kwargs).with_changes(installers=(installer,)),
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

        class First(ClockInstanceInstaller):
            def install(self, container: LoomContainer) -> None:
                calls.append("first")
                super().install(container)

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


class TestCreateAppInstalled:
    def test_resolves_the_store_plugins_from_the_installed_it_is_given(
        self, fixture_project: ProjectFactory
    ) -> None:
        config = fixture_project()
        installed = InstalledEntryPoints(())

        with pytest.raises(ConfigError, match="Unknown store plugin 'sqlalchemy'"):
            create_app(config, environment="test", installed=installed)
