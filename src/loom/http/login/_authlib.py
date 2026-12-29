"""The identity provider reached with Authlib: the only module that imports it."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Any, Final

from authlib.common.errors import AuthlibBaseError
from authlib.integrations.base_client import BaseApp, FrameworkIntegration
from authlib.integrations.base_client.async_app import AsyncOAuth2Mixin
from authlib.integrations.base_client.async_openid import AsyncOpenIDMixin
from authlib.integrations.httpx_client import AsyncOAuth2Client
from joserfc.errors import JoseError

from loom.core.errors.summary import ErrorSummary
from loom.http.auth.errors import AuthenticationUnavailable, InvalidCredentials
from loom.http.login._login import Attempt
from loom.http.login.config import LoginConfig

_TIMEOUT_SECONDS: Final = 25
"""The most a login waits: over the 20 s in which Cognito gives up on its own triggers,
under the 29 s of API Gateway."""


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
            issuer=config.issuer,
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
        async with self._provider_errors():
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
        async with self._provider_errors():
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
            raise InvalidCredentials() from exc
        if person is None:
            raise InvalidCredentials()

    @asynccontextmanager
    async def _provider_errors(self) -> AsyncGenerator[None]:
        """Tell what the provider refused from what it could not answer in time.

        An outage names the class of its cause, never its text: a provider may
        repeat in it what it was sent.
        """
        try:
            async with asyncio.timeout(_TIMEOUT_SECONDS):
                yield
        except (AuthenticationUnavailable, InvalidCredentials):
            raise
        except Exception as exc:
            if isinstance(exc, AuthlibBaseError) and exc.error == "invalid_grant":
                raise InvalidCredentials() from exc
            cause = ErrorSummary.message_for(exc)
            raise AuthenticationUnavailable(f"the identity provider failed: {cause}") from None
