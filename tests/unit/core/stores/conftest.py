"""Fixtures for the tests of ``loom.core.stores``."""

from __future__ import annotations

from typing import Any, Protocol

import pytest

from loom.core.config import ConfigContext
from loom.core.stores.database import DatabaseConfig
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


class Served(Protocol):
    """Read the default store of a document as a process serving one service does."""

    def __call__(self, document: dict[str, Any], service: str | None) -> DatabaseConfig: ...


@pytest.fixture
def served() -> Served:
    """Load ``stores.default`` through a context serving the given service."""

    def load(document: dict[str, Any], service: str | None) -> DatabaseConfig:
        return DatabaseConfig.load(ConfigContext.from_dict(document).serving(service), "default")

    return load
