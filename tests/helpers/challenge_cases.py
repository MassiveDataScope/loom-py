"""Mechanisms, request credentials and expected challenges for the HTTP acceptance cases."""

from collections.abc import Mapping
from dataclasses import dataclass, field
from types import MappingProxyType

from loom.http.auth.abc import Authenticator
from loom.http.auth.jwt import INVALID_TOKEN_CHALLENGE, JwtAuthenticator
from loom.testing import make
from loom.testing.jwt_auth import jwt_test_auth
from tests.helpers.authenticators import SUBJECT_HEADER, HeaderAuthenticator

_EMPTY: Mapping[str, str] = MappingProxyType({})


@dataclass(frozen=True, slots=True)
class ChallengeCase:
    """One mechanism and the requests and challenges it serves on either transport."""

    authenticator: Authenticator | None = None
    valid: Mapping[str, str] = field(default_factory=lambda: _EMPTY)
    refused: Mapping[str, str] = field(default_factory=lambda: _EMPTY)
    default_challenge: str = "Bearer"
    refusal_challenge: str = "Bearer"

    @classmethod
    def jwt(cls) -> "ChallengeCase":
        """Mint one good token and provide a malformed token for refusals."""
        jwt = jwt_test_auth()
        return make(
            cls,
            authenticator=JwtAuthenticator(jwt.config),
            valid=MappingProxyType({"Authorization": f"Bearer {jwt.token('reader')}"}),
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
