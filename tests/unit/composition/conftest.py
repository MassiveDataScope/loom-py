"""Fixtures shared by the tests that compose an application."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from pathlib import Path

import pytest
import pytest_asyncio

from tests.helpers.composition import ProjectFactory, application_openings, fixture_project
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
