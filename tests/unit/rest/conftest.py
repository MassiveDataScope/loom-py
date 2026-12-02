"""Fixtures shared by the REST unit tests."""

from __future__ import annotations

import pytest

from tests.helpers.composition import application_openings, fixture_project
from tests.helpers.served_error import ServedError

__all__ = ["application_openings", "fixture_project", "served_error"]


@pytest.fixture
def served_error() -> ServedError:
    """An application raising a given error, with its wire and handler observations."""
    return ServedError()
