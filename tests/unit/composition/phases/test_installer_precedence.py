"""A recipe override can replace a binding from a discovered installer."""

from loom.composition import Project
from loom.core.di.container import LoomContainer
from loom.core.di.installer import Installer
from loom.http.fastapi.runtime import FastAPIRuntime
from loom.testing import make
from loom.testing.overrides import Override, OverrideKind
from tests.helpers.composition import WithOverrides, scanning
from tests.helpers.package_writer import ScanPackage
from tests.unit.composition.phases.components import (
    AcmeInterface,
    AcmePing,
    AcmeRecord,
)


class LabelInstaller(Installer):
    """Register a label under the key an override can replace."""

    def install(self, container: LoomContainer) -> None:
        container.register_instance(str, "installer")


class TestInstallerPrecedence:
    def test_the_override_wins_over_the_discovered_installer(
        self, project: Project, scanned_package: ScanPackage
    ) -> None:
        project = scanning(
            project,
            scanned_package(AcmeRecord, AcmePing, AcmeInterface),
            scanned_package(LabelInstaller),
        )
        override = make(Override, kind=OverrideKind.INSTANCE, key=str, value="override")
        runtime = WithOverrides(FastAPIRuntime(), override.install)

        application = project.compose(runtime)

        assert application.kernel.container.resolve(str) == "override"
