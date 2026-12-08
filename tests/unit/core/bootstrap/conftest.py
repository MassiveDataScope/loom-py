"""Optional HTTP fixtures for kernel tests."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import pytest

if TYPE_CHECKING:
    from loom.rest.compiler import RouteSources


@pytest.fixture
def observer_routes() -> RouteSources:
    pytest.importorskip("fastapi")

    from loom.rest.compiler import RouteSources
    from loom.rest.model import RestInterface, RestRoute
    from loom.testing import make
    from tests.unit.core.bootstrap.test_kernel_execution_observer import _SimpleUseCase

    class ObserverInterface(RestInterface[Any]):
        prefix = "/test"
        routes = (make(RestRoute, use_case=_SimpleUseCase, method="GET", path="/"),)

    return make(RouteSources, python=[ObserverInterface])
