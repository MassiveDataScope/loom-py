"""A discoverable installer for the authenticator doubles transport tests already use."""

from loom.core.di.container import LoomContainer
from loom.core.di.installer import Installer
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


class AuthInstaller:
    """Expose an existing authenticator to composition through a scanned package."""

    def __init__(self, scanned_package: ScanPackage) -> None:
        self._scan = scanned_package

    def package(self, authenticator: object, *resources: Resource) -> str:
        """Register a package name whose installer binds this exact instance."""

        class DiscoveredAuthInstaller(Installer):
            def install(self, container: LoomContainer) -> None:
                container.register_instance(Authenticator, authenticator)

            def resources(self, container: LoomContainer) -> tuple[Resource, ...]:
                return resources

        return self._scan(DiscoveredAuthInstaller)
