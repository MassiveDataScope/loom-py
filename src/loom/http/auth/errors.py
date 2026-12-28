"""The errors of authenticating a request; free of any ASGI or framework type."""

from __future__ import annotations

import re
from typing import Final, TypeGuard

from loom.core.errors import InvalidValue, SystemError, Unauthenticated
from loom.core.errors.codes import ErrorCode

INVALID_TOKEN_CHALLENGE: Final = 'Bearer error="invalid_token"'  # noqa: S105
"""The challenge answering a bearer token that was presented and refused (RFC 6750 §3.1)."""

_TOKEN: Final = r"[!#$%&'*+.\-^_`|~0-9A-Za-z]+"  # noqa: S105
_TOKEN68: Final = r"[0-9A-Za-z._~+/\-]+=*"
_QUOTED_STRING: Final = r'"(?:[\t !\x23-\x5b\x5d-\x7e]|\\[\t \x21-\x7e])*"'
_AUTH_PARAM: Final = rf"({_TOKEN})[ \t]*=[ \t]*(?:{_TOKEN}|{_QUOTED_STRING})"
_AUTH_PARAM_PATTERN: Final = re.compile(_AUTH_PARAM)
_CHALLENGE: Final = re.compile(
    rf"{_TOKEN}(?: +(?:{_TOKEN68}|(?P<params>{_AUTH_PARAM}(?:[ \t]*,[ \t]*{_AUTH_PARAM})*)))?"
)
"""One ASCII RFC 9110 §11.3 challenge, safe for ASGI and Lambda HTTP."""


def is_challenge(value: object) -> TypeGuard[str]:
    """Whether *value* is one ASCII RFC 9110 challenge with unique parameter names."""
    if not isinstance(value, str) or (match := _CHALLENGE.fullmatch(value)) is None:
        return False
    names = [param[1].lower() for param in _AUTH_PARAM_PATTERN.finditer(match["params"] or "")]
    return len(names) == len(set(names))


class AuthenticationUnavailable(SystemError):
    """Raised by an authenticator that cannot decide on the credentials right now.

    An outage of something the mechanism depends on — an identity provider's
    key set, a session store, a revocation list — is neither a refusal nor a
    bug: a :class:`~loom.core.errors.SystemError` a retry may clear.  The
    lock of a private route
    (:meth:`~loom.http.auth.middleware.RequestCaller.identity_for`) raises it
    again, and :class:`~loom.http.errors.HttpErrorMapper` answers it with
    ``503 service_unavailable``: a ``401`` would make clients discard
    credentials that are still valid, and a ``500`` would report a bug where
    there is an outage.
    Any other exception an authenticator raises keeps propagating unchanged.

    The message goes to the server log, never to the caller, so it may name
    the unreachable dependency: the caller reads the mapper's generic ``5xx``
    message.  It must never carry the credential.  Chain the underlying
    error with ``raise ... from exc`` to keep its traceback.

    Args:
        message: Operator-facing description of what is unavailable.

    Example::

        try:
            keys = await self._jwks.fetch()
        except httpx.HTTPError as exc:
            raise AuthenticationUnavailable("issuer key set unreachable") from exc
    """

    def __init__(self, message: str = "Authentication is temporarily unavailable") -> None:
        super().__init__(message, code=ErrorCode.SERVICE_UNAVAILABLE)


class InvalidCredentials(Unauthenticated):
    """Raised by an authenticator refusing a credential the request presented.

    Expired, forged, malformed, unknown or for another audience: the reason
    stays unsaid, so the answer is no oracle. The lock never returns the
    authenticator's message; it raises its own.

    Args:
        message: Description safe to return to the caller.
        www_authenticate: A challenge to send as written, or ``None`` to use the
            mechanism's value. It may name the scheme and a registered error
            code. Exclude credentials, subjects, and reasons for refusal.

    Raises:
        InvalidValue: When *www_authenticate* is outside the challenge grammar.

    Example::

        if owner is None:
            raise InvalidCredentials()
    """

    __slots__ = ("_www_authenticate",)

    def __init__(
        self,
        message: str = "The credentials presented were refused.",
        *,
        www_authenticate: str | None = None,
    ) -> None:
        if www_authenticate is not None and not is_challenge(www_authenticate):
            raise InvalidValue("InvalidCredentials.www_authenticate must be one RFC 9110 challenge")
        super().__init__(message)
        self._www_authenticate = www_authenticate

    @property
    def www_authenticate(self) -> str | None:
        """The validated refusal challenge, or ``None`` to use the mechanism default."""
        return self._www_authenticate


__all__ = ["AuthenticationUnavailable", "InvalidCredentials"]
