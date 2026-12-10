"""Fixtures of the agent surfaces composed by ``create_app``."""

from __future__ import annotations

from typing import Any

import pytest

from loom.testing.jwt_auth import TEST_AUDIENCE, jwt_test_auth


@pytest.fixture
def audienceless_jwt() -> dict[str, Any]:
    """An ``app.rest.auth.jwt`` section that validates no ``aud`` claim."""
    return {"secret": jwt_test_auth().secret, "algorithms": ["HS256"]}


@pytest.fixture
def verifying_jwt(audienceless_jwt: dict[str, Any]) -> dict[str, Any]:
    """An ``app.rest.auth.jwt`` section that validates the ``aud`` claim."""
    return {**audienceless_jwt, "audience": TEST_AUDIENCE}
