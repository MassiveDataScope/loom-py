"""Fixtures shared by the REST route binding unit tests."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import pytest
from starlette.routing import Route

from loom.rest.model import RestInterface
from tests.helpers.compiled_routes import MountedApp, compile_columns, mounted_app, select_routes

__all__ = ["compile_columns", "mounted_app", "select_routes"]


@pytest.fixture
def mounted_endpoints(
    mounted_app: MountedApp,
) -> Callable[[type[RestInterface[Any]], str], list[Callable[..., object]]]:
    def select(interface: type[RestInterface[Any]], path: str) -> list[Callable[..., object]]:
        return [
            route.endpoint
            for route in mounted_app(interface).routes
            if isinstance(route, Route) and route.path == path
        ]

    return select
