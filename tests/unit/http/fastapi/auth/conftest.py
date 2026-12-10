"""Fixtures shared by the FastAPI authentication wiring tests."""

from __future__ import annotations

from pathlib import Path

import pytest

from tests.helpers.composition import NO_DOCS, ProjectFactory, signed_cursors
from tests.unit.http.doubles import JwtSection
from tests.unit.http.fastapi.auth.doubles import UnresolvedClaimsProject


@pytest.fixture
def unresolved_claims_project(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    jwt_section: JwtSection,
    fixture_project: ProjectFactory,
) -> UnresolvedClaimsProject:
    """Projects whose JWT claims resolve to nothing, composed under ``LOOM_ENV=development``."""
    monkeypatch.setenv("LOOM_ENV", "development")
    monkeypatch.delenv("NOPE_AUD", raising=False)
    monkeypatch.delenv("NOPE_ISS", raising=False)

    def write(
        silenced: tuple[str, ...] = (), unresolved: tuple[str, ...] = ("audience", "issuer")
    ) -> str:
        claims = {"audience": "${oc.env:NOPE_AUD,null}", "issuer": "${oc.env:NOPE_ISS,null}"}
        jwt = jwt_section(
            **{
                claim: placeholder if claim in unresolved else f"declared-{claim}"
                for claim, placeholder in claims.items()
            }
        )
        return fixture_project(
            rest={**NO_DOCS, "auth": {"jwt": jwt}},
            settings=signed_cursors(tmp_path),
            sections={"checks": {"silenced": list(silenced)}},
        )

    return write
