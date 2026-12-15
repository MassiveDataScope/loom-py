"""Doubles for the FastAPI authentication wiring tests."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from tests.helpers.composition import NO_DOCS, ProjectFactory
from tests.unit.http.doubles import JwtSection


@dataclass(frozen=True, slots=True)
class UnresolvedClaimsProject:
    """A project whose *unresolved* JWT claims resolve to nothing, with *silenced* deploy checks."""

    jwt_section: JwtSection
    fixture_project: ProjectFactory
    signed_cursors: dict[str, Any]

    def __call__(
        self,
        silenced: tuple[str, ...] = (),
        unresolved: tuple[str, ...] = ("audience", "issuer"),
    ) -> str:
        claims = {"audience": "${oc.env:NOPE_AUD,null}", "issuer": "${oc.env:NOPE_ISS,null}"}
        jwt = self.jwt_section(
            **{
                claim: placeholder if claim in unresolved else f"declared-{claim}"
                for claim, placeholder in claims.items()
            }
        )
        return self.fixture_project(
            rest={**NO_DOCS, "auth": {"jwt": jwt}},
            settings=self.signed_cursors,
            sections={"checks": {"silenced": list(silenced)}},
        )
