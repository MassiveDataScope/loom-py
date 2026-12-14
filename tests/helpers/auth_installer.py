"""A discoverable installer for the authenticator doubles transport tests already use."""

from pathlib import Path

import yaml

from loom.core.di.container import LoomContainer
from loom.core.di.installer import ConfiguredInstaller
from loom.core.model import LoomFrozenStruct
from loom.core.model.redaction import Secret
from loom.core.resources import Resource
from loom.http.auth.abc import Authenticator
from tests.helpers.package_writer import ScanPackage


class AuthSettings(LoomFrozenStruct, forbid_unknown_fields=True):
    """The installer's settings, separate from the transport's auth selector."""

    api_key: Secret[str] | None = None


class AuthInstaller:
    """Expose an existing authenticator to composition through a scanned package."""

    def __init__(self, scanned_package: ScanPackage) -> None:
        self._scan = scanned_package
        self.installs: list[object] = []

    def package(self, authenticator: object, *resources: Resource) -> str:
        """Register a package name whose installer binds this exact instance."""

        installs = self.installs

        class TestAuthInstaller(ConfiguredInstaller[AuthSettings]):
            section = "acme.api_key"
            settings_type = AuthSettings

            def install(self, container: LoomContainer) -> None:
                container.register_instance(Authenticator, authenticator)
                installs.append(authenticator)

            def resources(self, container: LoomContainer) -> tuple[Resource, ...]:
                return resources

        return self._scan(TestAuthInstaller)

    def in_config(self, path: str, authenticator: object, *resources: Resource) -> str:
        """Add a package if this case supplies an authenticator."""
        if authenticator is None:
            return path
        config = Path(path)
        written = yaml.safe_load(config.read_text(encoding="utf-8"))
        written["app"].setdefault("packages", []).append(self.package(authenticator, *resources))
        config.write_text(yaml.safe_dump(written), encoding="utf-8")
        return path
