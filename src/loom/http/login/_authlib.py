"""The identity provider reached with Authlib: the only module that imports it."""

from __future__ import annotations

from collections.abc import Generator
from contextlib import contextmanager
from typing import Any, Final

from authlib.common.errors import AuthlibBaseError
from authlib.integrations.base_client import BaseApp, FrameworkIntegration
from authlib.integrations.base_client.async_app import AsyncOAuth2Mixin
from authlib.integrations.base_client.async_openid import AsyncOpenIDMixin
from authlib.integrations.httpx_client import AsyncOAuth2Client
from joserfc.errors import JoseError

from loom.http.auth.errors import AuthenticationUnavailable, InvalidCredentials
from loom.http.login._login import Attempt
from loom.http.login.config import LoginConfig

_TIMEOUT_SECONDS: Final = 25
"""Over the 20 s Cognito takes to give up on its own triggers, under the 29 s of API Gateway."""


class _OpenIdClient(AsyncOAuth2Mixin, AsyncOpenIDMixin, BaseApp):
    """Authlib's OpenID Connect client, bound to no web framework."""

    client_cls = AsyncOAuth2Client


class AuthlibProvider:
    """The provider *config* names, reached with the client's secret, PKCE and a nonce.

    The provider's addresses and keys are read on the first login and kept.

    Args:
        config: The login settings.
    """

    def __init__(self, config: LoginConfig) -> None:
        self._config = config
        issuer = config.issuer.rstrip("/")
        self._client = _OpenIdClient(
            framework=FrameworkIntegration("loom"),
            client_id=config.client.id,
            client_secret=config.client.secret.reveal(),
            server_metadata_url=f"{issuer}/.well-known/openid-configuration",
            client_kwargs={
                "scope": " ".join(config.scopes),
                "code_challenge_method": "S256",
                "timeout": _TIMEOUT_SECONDS,
            },
            user_agent="loom",
        )

    async def authorize(self, attempt: Attempt, *, prompt: str | None) -> str:
        """The address where the person signs in, for *attempt*."""
        asked = {} if prompt is None else {"prompt": prompt}
        with self._reached():
            await self._check_issuer()
            address: dict[str, Any] = await self._client.create_authorization_url(
                self._config.callback,
                state=attempt.state,
                nonce=attempt.nonce,
                code_verifier=attempt.verifier,
                **asked,
            )
        return str(address["url"])

    async def exchange(self, code: str, attempt: Attempt) -> str:
        """The refresh token *code* is worth, once its identity token is verified."""
        with self._reached():
            await self._check_issuer()
            answer = await self._client.fetch_access_token(
                self._config.callback, code=code, code_verifier=attempt.verifier
            )
            await self._verify_identity(answer, attempt)
        token = answer.get("refresh_token")
        if not isinstance(token, str) or not token:
            raise AuthenticationUnavailable("the identity provider gave no refresh token")
        return token

    async def _verify_identity(self, answer: dict[str, Any], attempt: Attempt) -> None:
        """Refuse an *answer* without an identity token issued for this client and *attempt*."""
        try:
            person = await self._client.parse_id_token(answer, nonce=attempt.nonce)
        except (JoseError, AuthlibBaseError) as exc:
            raise InvalidCredentials("The login was refused.") from exc
        if person is None:
            raise InvalidCredentials("The login was refused.")

    async def _check_issuer(self) -> None:
        """Refuse a discovery document that speaks for another issuer (OpenID Discovery §4.3)."""
        metadata = await self._client.load_server_metadata()
        if metadata.get("issuer") != self._config.issuer:
            raise AuthenticationUnavailable("the discovery document names another issuer")

    @contextmanager
    def _reached(self) -> Generator[None]:
        """Tell what the provider refused from what it could not answer."""
        try:
            yield
        except (AuthenticationUnavailable, InvalidCredentials):
            raise
        except AuthlibBaseError as exc:
            if exc.error == "invalid_grant":
                raise InvalidCredentials("The login was refused.") from exc
            raise AuthenticationUnavailable("the identity provider failed") from exc
        except Exception as exc:
            raise AuthenticationUnavailable("the identity provider cannot be reached") from exc
