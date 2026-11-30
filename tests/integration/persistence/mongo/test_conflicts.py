"""``TestSecondaryUniqueIndex`` against a real MongoDB; see ``conftest.py``."""

from __future__ import annotations

import pytest

from tests.unit.core.repository.mongo.test_repository import TestSecondaryUniqueIndex

__all__ = ["TestSecondaryUniqueIndex"]

pytestmark = [pytest.mark.integration, pytest.mark.mongo]
