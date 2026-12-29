"""An OpenID Connect provider in memory, as strict as a real one about who asks."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import time
from typing import Any
from urllib.parse import parse_qs, urlsplit

import httpx2
import jwt as pyjwt

from tests.unit.http.auth.doubles import KeyMaterial

ISSUER = "https://idp.example.com"
CLIENT = ("shop-web", "1f0qk4n3v7client8secret2m5p9")

_KEY = KeyMaterial.rsa()
_FORGED = KeyMaterial.rsa()


class FakeProvider:
    """Answers the requests of a login, redeeming each code once for who asked for it.

    Attributes:
        is_down: Whether it refuses connections.
        claims: What replaces the claims of the identity token; ``None`` leaves one out.
        is_forged: Whether a key it does not publish signs the identity token.
        answer: What replaces the answer of the token endpoint: a status and a body.
        refresh_token: The refresh token it gives; ``None`` gives none.
        delay: Seconds it takes to answer each request.
        issuer: The issuer its discovery document names.
    """

    def __init__(self) -> None:
        self.is_down = False
        self.claims: dict[str, Any] = {}
        self.is_forged = False
        self.answer: tuple[int, dict[str, Any]] | None = None
        self.refresh_token: str | None = "refresh-ada"
        self.delay = 0.0
        self.issuer = ISSUER
        self._asked: dict[str, dict[str, str]] = {}

    def sign_in(self, address: str) -> dict[str, str]:
        """The person signs in at *address*; what the provider sends back to the application."""
        asked = {name: values[0] for name, values in parse_qs(urlsplit(address).query).items()}
        code = f"code-{len(self._asked)}"
        self._asked[code] = asked
        return {"code": code, "state": asked["state"]}

    async def handle(self, request: httpx2.Request) -> httpx2.Response:
        await asyncio.sleep(self.delay)
        if self.is_down:
            raise httpx2.ConnectError("connection refused", request=request)
        match request.url.path:
            case "/.well-known/openid-configuration":
                return httpx2.Response(200, json=self._discovery())
            case "/jwks":
                return httpx2.Response(200, json={"keys": [{**_KEY.public_jwk, "kid": "k1"}]})
            case "/token":
                return self._redeem(request)
        return httpx2.Response(404)

    def _discovery(self) -> dict[str, Any]:
        return {
            "issuer": self.issuer,
            "authorization_endpoint": f"{ISSUER}/authorize",
            "token_endpoint": f"{ISSUER}/token",
            "jwks_uri": f"{ISSUER}/jwks",
            "id_token_signing_alg_values_supported": ["RS256"],
        }

    def _redeem(self, request: httpx2.Request) -> httpx2.Response:
        if self.answer is not None:
            status, body = self.answer
            return httpx2.Response(status, json=body)
        credentials = base64.b64encode(":".join(CLIENT).encode()).decode()
        if request.headers["authorization"] != f"Basic {credentials}":
            return httpx2.Response(401, json={"error": "invalid_client"})
        form = {name: values[0] for name, values in parse_qs(request.content.decode()).items()}
        asked = self._asked.pop(form["code"], None)
        if asked is None or not self._is_who_asked(form, asked):
            return httpx2.Response(400, json={"error": "invalid_grant"})
        return httpx2.Response(
            200,
            json={
                "token_type": "Bearer",
                "expires_in": 600,
                "access_token": "access",
                **({} if self.refresh_token is None else {"refresh_token": self.refresh_token}),
                "id_token": self._identity_token(asked["nonce"]),
            },
        )

    @staticmethod
    def _is_who_asked(form: dict[str, str], asked: dict[str, str]) -> bool:
        digest = hashlib.sha256(form["code_verifier"].encode()).digest()
        challenge = base64.urlsafe_b64encode(digest).decode().rstrip("=")
        return (challenge, "S256", form["redirect_uri"]) == (
            asked["code_challenge"],
            asked["code_challenge_method"],
            asked["redirect_uri"],
        )

    def _identity_token(self, nonce: str) -> str:
        now = int(time.time())
        claims = {
            "iss": ISSUER,
            "aud": CLIENT[0],
            "sub": "ada",
            "iat": now,
            "exp": now + 600,
            "nonce": nonce,
            **self.claims,
        }
        kept = json.loads(json.dumps({k: v for k, v in claims.items() if v is not None}))
        key = _FORGED if self.is_forged else _KEY
        return pyjwt.encode(kept, key.private_key, "RS256", headers={"kid": "k1"})  # type: ignore[arg-type]
