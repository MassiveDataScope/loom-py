"""Fixtures for the tests of ``loom.core.stores``."""

from __future__ import annotations

import pytest

from loom.core.stores.encryption import FieldCipher

_KEYS = {"2027": bytes(range(32)), "2026": bytes(range(32, 64))}


@pytest.fixture(scope="module")
def cipher() -> FieldCipher:
    """The cipher of the two test keys, sealing with ``2027``."""
    return FieldCipher(keys=_KEYS, current_key_id="2027")


@pytest.fixture(scope="module")
def old_cipher() -> FieldCipher:
    """The same keys, sealing with ``2026``."""
    return FieldCipher(keys=_KEYS, current_key_id="2026")
