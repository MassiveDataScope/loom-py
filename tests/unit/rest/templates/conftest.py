"""Fixtures of the template interface tests."""

from __future__ import annotations

import sys
import types

import pytest

from loom.rest.discovery import RestRoutes
from tests.helpers.composition import composition_project, store_context
from tests.unit.rest.doubles import ReadScannedRoutes

_SCAN = "rest_template_scan"


@pytest.fixture
def scanned_routes(monkeypatch: pytest.MonkeyPatch) -> ReadScannedRoutes:
    """Read the REST declarations of an application whose scan finds the given classes."""

    def read(*classes: type) -> RestRoutes:
        module = types.ModuleType(classes[0].__module__)
        module.__dict__.update({cls.__name__: cls for cls in classes})
        monkeypatch.setitem(sys.modules, _SCAN, module)
        return RestRoutes(
            composition_project(store_context(app={"name": "demo", "packages": [_SCAN]}))
        )

    return read
