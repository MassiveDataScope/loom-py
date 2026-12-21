"""Doubles for the FastAPI authentication wiring tests."""

from __future__ import annotations

from dataclasses import dataclass

from tests.helpers.composition import NO_DOCS, ProjectFactory, SignedCursors
from tests.unit.http.doubles import DeclaredJwt


@dataclass(frozen=True, slots=True)
class UnresolvedClaimsProject:
    """A project whose *unresolved* JWT claims resolve to nothing, with *silenced* deploy checks."""

    declared_jwt: DeclaredJwt
    fixture_project: ProjectFactory
    signed_cursors: SignedCursors

    def __call__(
        self,
        silenced: tuple[str, ...] = (),
        unresolved: tuple[str, ...] = ("audience", "issuer"),
    ) -> str:
        claims = {"audience": "${oc.env:NOPE_AUD,null}", "issuer": "${oc.env:NOPE_ISS,null}"}
        jwt = self.declared_jwt.section(
            **{
                claim: placeholder if claim in unresolved else f"declared-{claim}"
                for claim, placeholder in claims.items()
            }
        )
        return self.fixture_project(
            rest={**NO_DOCS, "auth": {"jwt": jwt}},
            settings=self.signed_cursors.settings,
            sections={
                "secrets": {**self.declared_jwt.secrets, **self.signed_cursors.secrets},
                "checks": {"silenced": list(silenced)},
            },
        )
