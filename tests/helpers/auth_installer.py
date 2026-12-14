"""A discoverable installer for the authenticator doubles transport tests already use."""

from itertools import count
from typing import Protocol, Self

from loom.core.config import ConfigContext
from loom.core.di.container import LoomContainer
from loom.core.di.installer import ConfiguredInstaller
from loom.core.model import LoomFrozenStruct
from loom.core.model.redaction import Secret
from loom.core.resources import Resource
from loom.http.auth.abc import Authenticator
from tests.helpers.package_writer import ScanPackage

CUSTOM_AUTH = {"custom": True}
CUSTOM_LAMBDA = {
    "handler": "entry.handler",
    "functions": {
        "api": {
            "trigger": {
                "source": "http",
                "interfaces": ["ConfigPingInterface"],
                "auth": CUSTOM_AUTH,
            }
        }
    },
}
AUTH_SENTINEL = "secret-that-must-stay-in-the-installer"


class AuthProjectWriter(Protocol):
    def __call__(self, *, packages: tuple[str, ...] = ...) -> str: ...


class AuthSettings(LoomFrozenStruct, forbid_unknown_fields=True):
    """The installer's settings, separate from the transport's auth selector."""

    api_key: Secret[str] | None = None


class AuthInstaller:
    """Expose an existing authenticator to composition through a scanned package."""

    def __init__(self, scanned_package: ScanPackage) -> None:
        self._scan = scanned_package
        self._packages = count()
        self.stages: list[str] = []

    def package(self, authenticator: object, *resources: Resource) -> str:
        """Register a package name whose installer binds this exact instance."""

        stages = self.stages

        class DiscoveredAuthInstaller(ConfiguredInstaller[AuthSettings]):
            section = "acme.api_key"
            settings_type = AuthSettings

            @classmethod
            def check_config(cls, config: ConfigContext) -> None:
                stages.append("shape")
                super().check_config(config)

            @classmethod
            def from_config(cls, config: ConfigContext) -> Self:
                stages.append("startup decode")
                return super().from_config(config)

            def install(self, container: LoomContainer) -> None:
                container.register_instance(Authenticator, authenticator)
                stages.append("install")

            def resources(self, container: LoomContainer) -> tuple[Resource, ...]:
                return resources

        DiscoveredAuthInstaller.__qualname__ += f".{next(self._packages)}"
        return self._scan(DiscoveredAuthInstaller)

    def in_config(
        self, write: AuthProjectWriter, authenticator: Authenticator | None, *resources: Resource
    ) -> str:
        """Write with the binding, or return the path untouched when no authenticator is given."""
        if authenticator is None:
            return write()
        return write(packages=(self.package(authenticator, *resources),))
