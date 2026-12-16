"""The kernel hands its executor the ``ElevationSink`` bound once the modules ran."""

from __future__ import annotations

from loom.core.authz import AuthzProduct
from loom.core.authz.elevation import ElevationSink
from loom.core.bootstrap import create_kernel
from loom.core.bootstrap.kernel import KernelRecipe
from loom.core.di.container import LoomContainer
from loom.testing import make
from tests.helpers.elevation import Product
from tests.unit.core.authz._elevation_doubles import ElevatesEditor, FakeSink
from tests.unit.core.bootstrap.kernel.components import AcmeConfig, AcmePing


class TestKernelElevationBinding:
    async def test_the_sink_a_module_bound_is_the_executors(
        self, elevation_product: Product
    ) -> None:
        sink = make(FakeSink)

        def binds_sink(container: LoomContainer) -> None:
            container.register_instance(ElevationSink, sink)
            container.register_instance(AuthzProduct, elevation_product)

        kernel = create_kernel(config=AcmeConfig(), use_cases=[AcmePing], modules=[binds_sink])

        assert await sink.elevations_through(kernel) == ["editor"]
        assert kernel.container.resolve(ElevationSink) is sink

    async def test_installed_on_a_container_the_bound_sink_is_the_executors(
        self, elevation_product: Product
    ) -> None:
        sink = make(FakeSink)
        container = KernelRecipe.container()
        container.register_instance(ElevationSink, sink)
        container.register_instance(AuthzProduct, elevation_product)

        kernel = make(KernelRecipe, use_cases=[AcmePing]).install(container)

        assert await sink.elevations_through(kernel) == ["editor"]
        assert container.resolve(ElevationSink) is sink

    async def test_without_any_sink_an_elevation_flags_nothing(
        self, elevation_product: Product
    ) -> None:
        container = KernelRecipe.container()
        container.register_instance(AuthzProduct, elevation_product)
        kernel = make(KernelRecipe, use_cases=[AcmePing]).install(container)

        assert await kernel.executor.run(ElevatesEditor, factory=kernel.factory) is None
        assert kernel.container.resolve_or_none(ElevationSink) is None
