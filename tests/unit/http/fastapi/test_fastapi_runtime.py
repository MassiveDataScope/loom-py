"""The HTTP entry point is the FastAPI adapter mounted on the shared composition."""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from loom.composition import CompositionErrorCode, CompositionStateError, Project
from loom.composition import create_app as compose
from loom.http.fastapi.app import create_app
from loom.http.fastapi.runtime import FastAPIRuntime
from tests.helpers.composition import ProjectFactory
from tests.helpers.openapi import AppSurface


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
