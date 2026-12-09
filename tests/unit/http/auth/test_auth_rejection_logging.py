"""A rejected request has to leave a trace the operator can correlate.

The 401 body says nothing on purpose -- no oracle for whoever is probing -- but the
same silence in the server log means a stolen token being replayed, or someone
walking the endpoints, is invisible. The response and the log are different
audiences, and only the response has an attacker in it.
"""

from __future__ import annotations

import logging
from typing import Any

import pytest

from loom.core.identity import Identity
from loom.core.log_names import LogField
from loom.http.auth.abc import Authenticator
from loom.http.auth.middleware import AuthenticationMiddleware
from loom.http.event import HttpEvent
from loom.testing import make
from tests.helpers.asgi import AsgiRecorder, RecordingApp, http_scope
from tests.helpers.authenticators import AcceptingAuthenticator, RefusingAuthenticator
from tests.helpers.loggers import CapturedLog
from tests.unit.http.auth.doubles import OPEN_PATH

_REFUSED_CALL: dict[str, Any] = {"path": "/v1/catalog/search", "client": ("203.0.113.7", 54321)}

_REFUSAL = (
    HttpEvent.AUTHENTICATION_REFUSED,
    logging.INFO,
    {LogField.HTTP_REQUEST_METHOD: "GET"},
    "",
)


class TestAuthRejectionLogging:
    @pytest.mark.parametrize(
        "client", [_REFUSED_CALL["client"], None], ids=["with-address", "without-address"]
    )
    async def test_a_refusal_logs_the_event_and_the_method_at_info(
        self,
        client: tuple[str, int] | None,
        middleware: AuthenticationMiddleware,
        auth_log: CapturedLog,
    ) -> None:
        """At DEBUG it would not survive a production log level, which is where it matters.

        A refusal names what was attempted by its method, never the raw path or the
        client, and ASGI allows ``client`` to be absent without losing the event.
        """
        await AsgiRecorder().call(middleware, http_scope(path=_REFUSED_CALL["path"], client=client))

        assert auth_log.entries == [_REFUSAL]

    async def test_the_log_never_carries_the_credential(
        self, middleware: AuthenticationMiddleware, auth_log: CapturedLog
    ) -> None:
        """A log that holds the bearer token turns log access into API access."""
        headers = [(b"authorization", b"Bearer eyJhbGciOiJFZERTQSJ9.c3VwZXItc2VjcmV0.c2lnbmF0dXJl")]

        await AsgiRecorder().call(middleware, http_scope(**_REFUSED_CALL, headers=headers))

        assert "c3VwZXItc2VjcmV0" not in auth_log.rendered_text

    @pytest.mark.parametrize(
        ("authenticator", "path"),
        [
            (AcceptingAuthenticator(make(Identity, subject="a@b.c", roles=("r",))), "/v1/catalog"),
            (RefusingAuthenticator(), OPEN_PATH),
        ],
        ids=["accepted", "excluded-path"],
    )
    async def test_a_request_that_is_not_refused_is_not_logged(
        self, authenticator: Authenticator, path: str, auth_log: CapturedLog
    ) -> None:
        """Otherwise the signal drowns: every request would look like a refusal."""
        served = AuthenticationMiddleware(
            RecordingApp(), authenticator=authenticator, exclude_paths=(OPEN_PATH,)
        )

        await AsgiRecorder().call(served, http_scope(path=path))

        assert auth_log.entries == []
