"""Codecs used by the cursor contract tests."""

import secrets

import pytest

from loom.core.stores.repository import CursorCodec


@pytest.fixture
def codec() -> CursorCodec:
    key_id = "current"
    return CursorCodec(
        signing="signed", keys={key_id: secrets.token_bytes(32)}, current_key_id=key_id
    )


@pytest.fixture
def unsigned() -> CursorCodec:
    return CursorCodec(signing="unsigned")
