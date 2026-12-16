"""The composition binds its elevation sink before start-up builds anything, executor included."""

from __future__ import annotations

from collections.abc import Callable
from importlib.metadata import entry_points

import pytest

from loom.composition import Project
from loom.core.authz.elevation import ElevationSink
from loom.core.authz.product import AUTHZ_ENTRY_POINT_GROUP
from loom.core.bootstrap.kernel import Kernel
from loom.core.config import ConfigError
from loom.core.di.container import LoomContainer
from loom.core.di.scope import Scope
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.core.stores.elevation import ScopedElevationSink
from loom.testing import make
from tests.helpers.call_counts import CallCounter
from tests.helpers.composition import Serving
from tests.helpers.elevation import Product
from tests.unit.composition.phases.components import AcmeRecord
from tests.unit.composition.phases.conftest import RecordingStoreElevation
from tests.unit.core.authz._elevation_doubles import ElevatesEditor


class AcmeSinkUser:
    """An ``APPLICATION`` service that takes the elevation sink when it is built."""

    def __init__(self, sink: ElevationSink) -> None:
        self.sink = sink

    @classmethod
    def install(cls, container: LoomContainer) -> None:
        container.register(cls, cls, scope=Scope.APPLICATION)


class TestElevationSink:
    async def _executing_sink(self, kernel: Kernel) -> object:
        with CallCounter(ScopedElevationSink.set_flag.__code__) as calls:
            await kernel.executor.run(ElevatesEditor, factory=kernel.factory)
        (sink,) = calls.receivers
        return sink

    async def test_the_executor_elevates_through_the_store(
        self, elevation_project: Project, store_elevation: RecordingStoreElevation
    ) -> None:
        kernel = elevation_project.compose(Serving(AcmeRecord)).kernel

        sink = await self._executing_sink(kernel)

        assert sink is kernel.container.resolve(ElevationSink)
        assert store_elevation.flags == ["editor"]

    async def test_the_sink_is_bound_before_the_application_services_are_built(
        self, elevation_project: Project
    ) -> None:
        kernel = elevation_project.compose(
            Serving(AcmeRecord, overrides=(AcmeSinkUser.install,))
        ).kernel

        sink = await self._executing_sink(kernel)

        resolved = kernel.container.resolve(ElevationSink)
        assert sink is resolved
        assert kernel.container.resolve(AcmeSinkUser).sink is resolved


class TestAuthzProductComposition:
    def test_composition_refuses_a_product_naming_an_unknown_scope(
        self,
        elevation_project: Project,
        elevation_product: Product,
        project_with_authz: Callable[[Project, object], Project],
    ) -> None:
        invalid = make(
            Product,
            catalog=elevation_product.catalog,
            elevations={"unknown": elevation_product.delegate},
        )
        project = project_with_authz(elevation_project, invalid)

        with pytest.raises(
            ConfigError, match="AuthzProduct.elevations names unknown scope 'unknown'"
        ):
            project.compose(Serving(AcmeRecord))

    def test_composition_refuses_a_malformed_entry_without_an_elevating_store(
        self, project: Project, project_with_authz: Callable[[Project, object], Project]
    ) -> None:
        project = project_with_authz(project, object())

        with pytest.raises(
            TypeError, match="an authz entry point does not provide an AuthzProduct"
        ):
            project.compose(Serving(AcmeRecord))

    def test_composing_reads_the_authz_entry_point_group_once(
        self, elevation_project: Project, elevation_product: Product
    ) -> None:
        with (
            CallCounter(InstalledEntryPoints.in_group.__code__, argument="group") as groups,
            CallCounter(entry_points.__code__, argument="params") as metadata,
        ):
            kernel = elevation_project.compose(Serving(AcmeRecord)).kernel

        assert (groups.receivers.count(AUTHZ_ENTRY_POINT_GROUP), metadata.receivers) == (1, [])
        assert kernel.factory.build(ElevatesEditor).editor.product is elevation_product

    async def test_two_elevations_read_no_entry_point(self, elevation_project: Project) -> None:
        kernel = elevation_project.compose(Serving(AcmeRecord)).kernel

        with (
            CallCounter(InstalledEntryPoints.in_group.__code__, argument="group") as groups,
            CallCounter(entry_points.__code__, argument="params") as metadata,
        ):
            for _ in range(2):
                await kernel.executor.run(ElevatesEditor, factory=kernel.factory)

        assert (groups.receivers, metadata.receivers) == ([], [])
