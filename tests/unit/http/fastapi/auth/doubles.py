"""Doubles for the FastAPI authentication wiring tests."""

from __future__ import annotations

from dataclasses import dataclass

from fastapi import APIRouter, FastAPI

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
        hand_added_paths: tuple[str, ...] = (),
    ) -> str:
        claims = {"audience": "${oc.env:NOPE_AUD,null}", "issuer": "${oc.env:NOPE_ISS,null}"}
        jwt = self.declared_jwt.section(
            **{
                claim: placeholder if claim in unresolved else f"declared-{claim}"
                for claim, placeholder in claims.items()
            }
        )
        return self.fixture_project(
            rest={
                **NO_DOCS,
                "auth": {"jwt": jwt},
                "hand_added_paths": list(hand_added_paths),
            },
            settings=self.signed_cursors.settings,
            sections={
                "secrets": {**self.declared_jwt.secrets, **self.signed_cursors.secrets},
                "checks": {"silenced": list(silenced)},
            },
        )


class HandAdded:
    """Each way an application adds the path ``/reports`` beside loom's routes."""

    @staticmethod
    async def answer() -> str:
        return "report"

    @classmethod
    def route(cls, app: FastAPI) -> None:
        app.get("/reports")(cls.answer)

    @classmethod
    def router(cls, app: FastAPI) -> None:
        router = APIRouter()
        router.get("/reports")(cls.answer)
        app.include_router(router)

    @classmethod
    def prefixed_router(cls, app: FastAPI) -> None:
        router = APIRouter()
        router.get("")(cls.answer)
        app.include_router(router, prefix="/reports")

    @classmethod
    def mount(cls, app: FastAPI) -> None:
        app.mount("/reports", FastAPI())

    @classmethod
    def websocket(cls, app: FastAPI) -> None:
        app.websocket("/reports")(cls.answer)
