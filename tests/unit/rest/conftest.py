"""Fixtures shared by the REST unit tests."""

from __future__ import annotations

from typing import Any

import pytest

from loom.core.engine.compiler import UseCaseCompiler
from loom.core.use_case.use_case import UseCase
from loom.rest.compiler import CompiledRoute, RestInterfaceCompiler
from loom.rest.model import RestInterface, RestRoute
from loom.testing import make
from tests.helpers.composition import application_openings, fixture_project
from tests.helpers.served_error import ServedError
from tests.unit.rest.doubles import CompileRoute

__all__ = ["application_openings", "fixture_project", "served_error"]


@pytest.fixture
def served_error() -> ServedError:
    """An application raising a given error, with its wire and handler observations."""
    return ServedError()


@pytest.fixture
def compile_route() -> CompileRoute:
    """Build and compile one route with stable method and path defaults."""

    def compile_one(
        use_case: type[UseCase[Any, Any]], *, sortable: tuple[str, ...] | None = None
    ) -> CompiledRoute:
        class Interface(RestInterface[Any]):
            __qualname__ = "Parcels"
            prefix = "/parcels"
            routes = (
                make(RestRoute, use_case=use_case, method="GET", path="/", sortable=sortable),
            )

        compiler = UseCaseCompiler()
        compiler.compile(use_case)
        (route,) = RestInterfaceCompiler(compiler).compile(Interface)
        return route

    return compile_one
