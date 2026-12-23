"""The HTTP entry point is the FastAPI adapter mounted on the shared composition."""

from __future__ import annotations

from typing import Any, cast

import pytest
from fastapi.testclient import TestClient

from loom.composition import CompositionErrorCode, CompositionStateError, Project
from loom.composition import create_app as compose
from loom.core.errors import InvalidType
from loom.core.stores.repository import CursorCodec
from loom.core.stores.repository.query import PaginationMode
from loom.core.use_case.use_case import UseCase
from loom.http.fastapi.app import create_app
from loom.http.fastapi.runtime import CompiledApi, FastAPIRuntime
from loom.rest._selection import InterfaceCompilationError, RouteSelection
from loom.rest.model import RestApiDefaults, RestInterface, RestRoute
from loom.testing import HttpTestHarness, Override, make
from tests.helpers.compiled_routes import SelectRoutes
from tests.helpers.composition import ProjectFactory
from tests.helpers.openapi import AppSurface
from tests.unit.http.fastapi.doubles import BuildKernel


class AcmePingUseCase(UseCase[Any, str]):
    async def execute(self) -> str:
        return "pong"


class PingInterface(RestInterface[str]):
    prefix = "/ping"
    routes = (make(RestRoute, use_case=AcmePingUseCase, method="GET", path="/"),)


class TestFastApiRuntime:
    def test_the_shortcut_and_the_adapter_serve_the_same_application(
        self,
        fixture_project: ProjectFactory,
    ) -> None:
        shortcut = create_app(fixture_project("shortcut"), environment="test")
        composed = compose(fixture_project("adapter"), runtime=FastAPIRuntime(), environment="test")

        assert AppSurface(shortcut).operations() == AppSurface(composed).operations()
        assert (
            AppSurface(shortcut).openapi().paths.keys()
            == AppSurface(composed).openapi().paths.keys()
        )
        with TestClient(shortcut) as first, TestClient(composed) as second:
            assert first.get("/health").json() == second.get("/health").json()
            assert first.get("/ping/").json() == second.get("/ping/").json() == "pong"

    def test_the_lifespan_opens_the_application_once_and_closes_it(
        self, fixture_project: ProjectFactory, application_openings: list[str]
    ) -> None:
        app = create_app(fixture_project(), environment="test")

        assert application_openings == []
        with TestClient(app) as client:
            client.get("/ping/")
            client.get("/ping/")
            assert application_openings == ["open"]

        assert application_openings == ["open", "close"]

    def test_a_yaml_route_over_a_discovered_use_case_adds_no_model(
        self, yaml_discovered_use_case: Project
    ) -> None:
        application = yaml_discovered_use_case.compose(FastAPIRuntime())

        assert application.discovered.models == ()

    def test_mount_before_recipe_is_refused(
        self,
    ) -> None:
        adapter = FastAPIRuntime()
        application = object()
        with pytest.raises(
            CompositionStateError, match="FastAPIRuntime.mount .* call recipe first"
        ) as raised:
            adapter.mount(application)  # type: ignore[arg-type]
        assert raised.value.issue.code is CompositionErrorCode.RUNTIME_RECIPE_MISSING

    def test_a_second_recipe_on_the_same_adapter_is_refused(
        self, fixture_project: ProjectFactory
    ) -> None:
        adapter = FastAPIRuntime()
        compose(fixture_project("first"), runtime=adapter, environment="test")

        second = fixture_project("second")
        with pytest.raises(
            CompositionStateError, match="one runtime instance composes one application"
        ) as raised:
            compose(second, runtime=adapter, environment="test")
        assert raised.value.issue.code is CompositionErrorCode.RUNTIME_ALREADY_COMPOSED

    def test_a_second_mount_on_the_same_adapter_is_refused(
        self, fixture_project: ProjectFactory
    ) -> None:
        """One recipe serves one application: its routes and their locks are mounted once."""
        adapter = FastAPIRuntime()
        application = Project.load(fixture_project("first"), environment="test").compose(adapter)
        adapter.mount(application)

        with pytest.raises(
            CompositionStateError,
            match=(
                "^FastAPIRuntime.mount serves one application per recipe; create another runtime$"
            ),
        ) as raised:
            adapter.mount(application)
        assert raised.value.issue.code is CompositionErrorCode.RUNTIME_ALREADY_MOUNTED


class TestCompiledApi:
    @pytest.mark.parametrize(
        ("arguments", "match"),
        [({}, "routes"), ({"interfaces": []}, "interfaces")],
        ids=["routes-missing", "interfaces-keyword"],
    )
    def test_routes_are_the_one_way_to_name_the_interfaces_to_compile(
        self, build_kernel: BuildKernel, arguments: dict[str, Any], match: str
    ) -> None:
        kernel = build_kernel(AcmePingUseCase)

        with pytest.raises(TypeError, match=match):
            CompiledApi.from_kernel(kernel, **arguments)

    def test_invalid_route_sources_report_a_rest_compilation_error(
        self, build_kernel: BuildKernel
    ) -> None:
        kernel = build_kernel(AcmePingUseCase)

        with pytest.raises(InvalidType) as error:
            CompiledApi.from_kernel(kernel, routes=cast(RouteSelection, []), authenticates=False)

        assert str(error.value) == (
            "REST routes must be a RouteSelection instance, got list. "
            "Pass RouteSources.from_interfaces(python=[...]).select_routes()."
        )

    def test_a_bare_sequence_names_route_sources(self, build_kernel: BuildKernel) -> None:
        kernel = build_kernel(AcmePingUseCase)

        with pytest.raises(TypeError, match="RouteSelection"):
            CompiledApi.from_kernel(
                kernel, cast(RouteSelection, [PingInterface]), authenticates=False
            )

    def test_an_uncompiled_use_case_raises(
        self, build_kernel: BuildKernel, select_routes: SelectRoutes
    ) -> None:
        kernel = build_kernel()
        routes = select_routes(PingInterface)

        with pytest.raises(InterfaceCompilationError, match="the kernel did not compile"):
            CompiledApi.from_kernel(kernel, routes, authenticates=False)

    @pytest.mark.parametrize(
        "codec_bindings",
        [(), (Override.instance(CursorCodec, CursorCodec.disabled()),)],
        ids=["no-codec-registered", "disabled-codec-registered"],
    )
    def test_a_cursor_route_without_a_cursor_key_fails_at_start_up_naming_it(
        self, codec_bindings: tuple[Override, ...]
    ) -> None:
        defaults = make(RestApiDefaults, pagination_mode=PaginationMode.CURSOR)
        harness = HttpTestHarness(overrides=codec_bindings)

        with pytest.raises(
            InterfaceCompilationError, match=r"PingInterface.*GET.*stores\.settings\.cursors"
        ):
            harness.build_app(interfaces=[PingInterface], defaults=defaults)
