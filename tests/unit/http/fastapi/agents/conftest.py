"""Fixtures of the HTTP agent surface's unit tests."""

from __future__ import annotations

import pytest

from loom.core.identity import Identity
from loom.testing import make


@pytest.fixture
def identity() -> Identity:
    """The caller a stream runs for; nothing here reads who it is."""
    return make(Identity)
