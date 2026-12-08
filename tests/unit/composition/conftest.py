"""Fixtures shared by the tests that compose an application."""

from __future__ import annotations

import asyncio
import sys
import types
from collections.abc import AsyncIterator, Callable, Mapping
from pathlib import Path

import pytest
import pytest_asyncio

from loom.composition import Project
from loom.core.config import ConfigContext
from loom.core.model import BaseModel, ColumnField
from loom.rest.model import RestInterface
from tests.helpers.composition import (
    ProjectFactory,
    application_openings,
    composition_project,
    fixture_project,
)
from tests.helpers.loops import event_loops

__all__ = ["application_openings", "event_loops", "fixture_project"]


@pytest.fixture
def boundary_http_config(fixture_project: ProjectFactory) -> Path:
    """Write a discoverable HTTP interface served by one Lambda function."""
    config = Path(fixture_project())
    with config.open("a", encoding="utf-8") as file:
        file.write(
            "\nlambda:\n"
            "  handler: entry.handler\n"
            "  functions:\n"
            "    public:\n"
            "      trigger:\n"
            "        source: http\n"
            "        interfaces: [ConfigPingInterface]\n"
        )
    return config


@pytest_asyncio.fixture
async def loop_errors() -> AsyncIterator[list[dict[str, object]]]:
    """Capture loop exception reports and restore the previous handler."""
    loop = asyncio.get_running_loop()
    handler = loop.get_exception_handler()
    reported: list[dict[str, object]] = []
    loop.set_exception_handler(lambda _, context: reported.append(context))
    try:
        yield reported
    finally:
        loop.set_exception_handler(handler)


@pytest.fixture
def generated_catalog_project(
    monkeypatch: pytest.MonkeyPatch,
) -> Callable[[Mapping[str, object]], Project]:
    """Discover an auto interface whose model belongs to the archive store."""

    class ArchivedRecord(BaseModel):
        __tablename__ = "archived_records"
        __store__ = "archive"

        id: int = ColumnField(primary_key=True)

    class Archive(RestInterface[ArchivedRecord]):
        prefix = "/archive"
        auto = True

    package = "_generated_catalog_scan"
    module = types.ModuleType(__name__)
    module.ArchivedRecord = ArchivedRecord
    module.Archive = Archive
    monkeypatch.setitem(sys.modules, package, module)

    def project(archive: Mapping[str, object]) -> Project:
        stores = {"archive": dict(archive)} if archive else {}
        return composition_project(
            ConfigContext.from_dict(
                {
                    "app": {"name": "archive", "packages": [package]},
                    "stores": {
                        "default": {"backend": "sqlalchemy", "url": "sqlite+aiosqlite:///"},
                        **stores,
                    },
                }
            )
        )

    return project
