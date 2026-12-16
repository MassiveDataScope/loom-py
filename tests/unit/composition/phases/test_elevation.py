"""The composition binds its elevation sink before start-up builds anything, executor included."""

from __future__ import annotations

import pytest

from loom.composition import Project
from loom.core.authz.elevation import ElevationSink
from loom.core.bootstrap.kernel import Kernel
from loom.core.di.container import LoomContainer
from loom.core.di.scope import Scope
from loom.core.stores.elevation import ScopedElevationSink
from tests.helpers.call_counts import CallCounter
from tests.helpers.composition import Serving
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


@pytest.mark.usefixtures("elevation_product")
class TestElevationSink:
    async def _executing_sink(self, kernel: Kernel) -> object:
        with CallCounter(ScopedElevationSink.set_flag.__code__) as calls:
            await kernel.executor.execute(ElevatesEditor())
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
