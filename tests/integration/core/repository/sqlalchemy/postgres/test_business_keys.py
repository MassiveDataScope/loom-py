"""Postgres skips a row by its business key with ``ON CONFLICT (business key) DO NOTHING``."""

from __future__ import annotations

import pytest

from tests.unit.core.repository.contract.test_business_keys import (
    TestContractIgnoreBusinessKey as TestContractIgnoreBusinessKey,
)

pytestmark = pytest.mark.integration
