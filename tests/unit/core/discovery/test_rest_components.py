"""A package scan hands its classes over for REST to discover routes."""

from __future__ import annotations

import pytest

from loom.composition import Project
from loom.core.use_case.use_case import UseCase
from loom.rest._discovery import RestRoutes


class RouteOnly(UseCase[object, str]):
    async def execute(self) -> str:
        return "pong"


class TestRestComponentsOfAScan:
    @pytest.mark.parametrize(
        ("rest_scan_project", "expected"),
        [
            pytest.param(True, ["PingInterface"], id="interface"),
            pytest.param(False, [], id="use-case-only"),
        ],
        indirect=["rest_scan_project"],
    )
    def test_discovers_the_interfaces_in_scanned_classes(
        self, rest_scan_project: Project, expected: list[str]
    ) -> None:
        selection = RestRoutes(rest_scan_project).select_routes()

        assert [served.interface.__name__ for served in selection.python] == expected

    def test_the_scan_does_not_collect_route_only_use_cases(
        self, rest_scan_project: Project
    ) -> None:
        assert [cls.__name__ for cls in rest_scan_project.discovered.use_cases] == ["Ping"]

    def test_adds_each_route_only_use_case_once(self, rest_scan_project: Project) -> None:
        routes = RestRoutes(rest_scan_project)

        assert [cls.__name__ for cls in routes.components.use_cases] == ["Ping", "RouteOnly"]
