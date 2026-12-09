"""Fixtures shared by the FastAPI adapter unit tests."""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

from loom.composition import Project
from loom.core.use_case.use_case import UseCase
from tests.helpers.composition import (
    application_openings,
    composition_project,
    store_context,
)
from tests.helpers.package_writer import EntryPointInstaller, PackageWriter, ScanPackage
from tests.helpers.served_error import served_error
from tests.unit.http.fastapi.doubles import LabelledRecord, ProbedBackend, SourceProject

__all__ = ["application_openings", "served_error"]


@pytest.fixture
def yaml_discovered_use_case(scanned_package: ScanPackage) -> Project:
    """A YAML route names a discovered use case whose main model is outside the scan."""

    class RecordLabel(UseCase[LabelledRecord, str]):
        read_only = True

        def __init__(self) -> None:
            super().__init__()

        async def execute(self) -> str:
            return "Sample"

    package = scanned_package(RecordLabel)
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


@pytest.fixture
def probed_backend(
    installed_entry_points: EntryPointInstaller, monkeypatch: pytest.MonkeyPatch
) -> type[ProbedBackend]:
    installed_entry_points(
        "loom.stores.plugins", probed=f"{ProbedBackend.__module__}:{ProbedBackend.__name__}"
    )
    monkeypatch.setattr(ProbedBackend, "ready", None)
    return ProbedBackend


_CLOCK_APP_SOURCE = '''\
"""Fixture app whose use case injects a port no repository provides."""

from __future__ import annotations

from typing import Any

from loom.core.model import BaseModel, ColumnField
from loom.core.use_case.use_case import UseCase
from loom.rest.model import RestInterface, RestRoute
from tests.unit.http.fastapi.doubles import Clock


class ClockRecord(BaseModel):
    __tablename__ = "clock_records_fixture"

    id: int = ColumnField(primary_key=True, autoincrement=True)


class NowUseCase(UseCase[ClockRecord, str]):
    def __init__(self, clock: Clock) -> None:
        super().__init__()
        self._clock = clock

    async def execute(self, **kwargs: Any) -> str:
        return self._clock.now()


class NowInterface(RestInterface[str]):
    prefix = "/now"
    routes = (RestRoute(use_case=NowUseCase, method="GET", path="/"),)
'''


@pytest.fixture
def source_project(tmp_path: Path, write_package: PackageWriter) -> SourceProject:
    def write(package: str, source: str) -> str:
        write_package(package, {"__init__.py": source})
        config = {
            "app": {"name": package.replace("_", "-"), "code_path": ".", "packages": [package]},
            "stores": {
                "default": {"backend": "sqlalchemy", "url": "sqlite+aiosqlite:///"},
                "settings": {"cursors": {"signing": "ephemeral"}},
            },
        }
        config_file = tmp_path / f"{package}.yaml"
        config_file.write_text(yaml.safe_dump(config), encoding="utf-8")
        return str(config_file)

    return write


@pytest.fixture
def clock_app_config(source_project: SourceProject) -> str:
    """The config of a project whose use case injects a :class:`Clock` nothing binds."""
    return source_project("loom_modules_fixture_app", _CLOCK_APP_SOURCE)
