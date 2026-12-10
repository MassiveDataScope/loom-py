"""The errors of authenticating a request; free of any ASGI or framework type."""

from __future__ import annotations

from loom.core.errors import SystemError, Unauthenticated
from loom.core.errors.codes import ErrorCode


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
    :class:`~loom.http.errors.HttpErrorMapper` answers it ``401`` with the
    ``Bearer error="invalid_token"`` challenge of RFC 6750 §3.1; a request
    that presented nothing the mechanism reads gets the plain
    :class:`Unauthenticated` challenge.

    Args:
        message: Description safe to return to the caller.

    Example::

        if owner is None:
            raise InvalidCredentials()
    """

    def __init__(self, message: str = "The credentials presented were refused.") -> None:
        super().__init__(message)


__all__ = ["AuthenticationUnavailable", "InvalidCredentials"]
