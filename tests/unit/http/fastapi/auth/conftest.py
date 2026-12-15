"""Fixtures shared by the FastAPI authentication wiring tests."""

from __future__ import annotations

from typing import Any

import pytest

from tests.helpers.composition import ProjectFactory
from tests.unit.http.doubles import JwtSection
from tests.unit.http.fastapi.auth.doubles import UnresolvedClaimsProject


@pytest.fixture
def unresolved_claims_project(
    signed_cursors: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
    jwt_section: JwtSection,
    fixture_project: ProjectFactory,
) -> UnresolvedClaimsProject:
    """Projects whose JWT claims resolve to nothing, composed under ``LOOM_ENV=development``."""
    monkeypatch.setenv("LOOM_ENV", "development")
    monkeypatch.delenv("NOPE_AUD", raising=False)
    monkeypatch.delenv("NOPE_ISS", raising=False)

    return UnresolvedClaimsProject(jwt_section, fixture_project, signed_cursors)
