"""Mechanisms, request credentials and expected challenges for the HTTP acceptance cases."""

from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Literal

from loom.http.auth.abc import Authenticator
from loom.http.auth.jwt import INVALID_TOKEN_CHALLENGE, JwtAuthenticator
from loom.testing import make
from loom.testing.jwt_auth import jwt_test_auth
from tests.helpers.authenticators import SUBJECT_HEADER, HeaderAuthenticator


@dataclass(frozen=True, slots=True, eq=False)
class ChallengeCase:
    """One mechanism and the requests and challenges it serves on either transport."""

    authenticator: Authenticator | None
    valid: Mapping[str, str]
    refused: Mapping[str, str]
    default_challenge: str = "Bearer"
    refusal_challenge: str = "Bearer"

    def attempt(self, kind: Literal["missing", "refused"]) -> tuple[Mapping[str, str], str]:
        """Return the request headers and expected challenge for a locked route."""
        return {
            "missing": ({}, self.default_challenge),
            "refused": (self.refused, self.refusal_challenge),
        }[kind]

    @classmethod
    def none(cls) -> "ChallengeCase":
        """Exercise routes served without a configured authenticator."""
        return make(cls, authenticator=None, valid={}, refused={})

    @classmethod
    def jwt(cls) -> "ChallengeCase":
        """Mint one good token and provide a malformed token for refusals."""
        jwt = jwt_test_auth()
        return make(
            cls,
            authenticator=JwtAuthenticator(jwt.config),
            valid=MappingProxyType(
                {"Authorization": f"Bearer {jwt.token('reader', ttl_seconds=3600)}"}
            ),
            refused=MappingProxyType({"Authorization": "Bearer malformed"}),
            refusal_challenge=INVALID_TOKEN_CHALLENGE,
        )

    @classmethod
    def header(cls, refusal_challenge: str | None = None) -> "ChallengeCase":
        """Use a subject header and optionally override the challenge on refusal."""
        return make(
            cls,
            authenticator=HeaderAuthenticator(refusal_challenge=refusal_challenge),
            valid=MappingProxyType({SUBJECT_HEADER: "reader"}),
            refused=MappingProxyType({SUBJECT_HEADER: " "}),
            default_challenge=HeaderAuthenticator.www_authenticate,
            refusal_challenge=refusal_challenge or HeaderAuthenticator.www_authenticate,
        )
