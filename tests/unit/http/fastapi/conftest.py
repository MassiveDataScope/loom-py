"""Fixtures shared by the FastAPI adapter unit tests."""

from __future__ import annotations

import sys
import types

import pytest

from loom.composition import Project
from loom.core.use_case.use_case import UseCase
from tests.helpers.composition import application_openings, composition_project
from tests.helpers.served_error import served_error
from tests.unit.rest._composition import store_context

__all__ = ["application_openings", "served_error"]


@pytest.fixture
def yaml_discovered_use_case(monkeypatch: pytest.MonkeyPatch) -> Project:
    """A YAML route names a discovered use case whose main model is outside the scan."""
    from tests.unit.rest.test_autocrud_capabilities import CapabilityRecord

    class RecordLabel(UseCase[CapabilityRecord, str]):
        read_only = True

        def __init__(self) -> None:
            super().__init__()

        async def execute(self) -> str:
            return "Sample"

    package = "_yaml_use_case_scan"
    module = types.ModuleType(__name__)
    module.RecordLabel = RecordLabel
    monkeypatch.setitem(sys.modules, package, module)
    return composition_project(
        store_context(
            app={
                "name": "records",
                "packages": [package],
                "job_service": "inline",
                "rest": {
                    "interfaces": {
                        "records": {
                            "prefix": "/records",
                            "routes": [
                                {"method": "GET", "path": "/", "use_case": f"{package}:RecordLabel"}
                            ],
                        }
                    }
                },
            }
        )
    )
