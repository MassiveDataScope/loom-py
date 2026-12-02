"""Fixtures shared by the REST unit tests."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import pytest

from loom.http.asgi import HttpErrorResponse
from tests.helpers.composition import application_openings, fixture_project
from tests.helpers.served_error import ServedError

__all__ = ["application_openings", "fixture_project", "response_detail", "served_error"]

DetailReader = Callable[[HttpErrorResponse], dict[str, Any]]


@pytest.fixture
def response_detail() -> DetailReader:
    """Read the structured detail from an HTTP error response."""
    return HttpErrorResponse.detail


@pytest.fixture
def served_error() -> ServedError:
    """An application raising a given error, with its wire and handler observations."""
    return ServedError()
