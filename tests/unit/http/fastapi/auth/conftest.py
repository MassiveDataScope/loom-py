"""Fixtures shared by the FastAPI authentication wiring tests."""

from __future__ import annotations

import pytest

from tests.helpers.composition import ProjectFactory, SignedCursors
from tests.unit.http.doubles import DeclaredJwt
from tests.unit.http.fastapi.auth.doubles import UnresolvedClaimsProject


@pytest.fixture
def unresolved_claims_project(
    signed_cursors: SignedCursors,
    monkeypatch: pytest.MonkeyPatch,
    declared_jwt: DeclaredJwt,
    fixture_project: ProjectFactory,
) -> UnresolvedClaimsProject:
    """Projects whose JWT claims resolve to nothing, composed under ``LOOM_ENV=local``."""
    monkeypatch.setenv("LOOM_ENV", "local")
    monkeypatch.delenv("NOPE_AUD", raising=False)
    monkeypatch.delenv("NOPE_ISS", raising=False)

    return UnresolvedClaimsProject(declared_jwt, fixture_project, signed_cursors)
