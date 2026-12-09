"""Optional HTTP fixtures for kernel tests."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import pytest

if TYPE_CHECKING:
    from loom.rest.model import RestInterface


@pytest.fixture
def observer_interface() -> type[RestInterface[Any]]:
    pytest.importorskip("fastapi")

    from loom.rest.model import RestInterface, RestRoute
    from loom.testing import make
    from tests.unit.core.bootstrap.test_kernel_execution_observer import _SimpleUseCase

    class ObserverInterface(RestInterface[Any]):
        prefix = "/test"
        routes = (make(RestRoute, use_case=_SimpleUseCase, method="GET", path="/"),)

    return ObserverInterface
