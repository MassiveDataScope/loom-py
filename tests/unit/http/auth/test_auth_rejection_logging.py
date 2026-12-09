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
from loom.http.auth.middleware import AuthenticationMiddleware
from loom.http.event import HttpEvent
from loom.testing import make
from tests.helpers.asgi import AsgiRecorder, RecordingApp, http_scope
from tests.helpers.authenticators import AcceptingAuthenticator, RefusingAuthenticator

_REFUSED_CALL: dict[str, Any] = {"path": "/v1/catalog/search", "client": ("203.0.113.7", 54321)}


class TestAuthRejectionLogging:
    async def test_a_refusal_is_logged_above_debug(
        self, middleware: AuthenticationMiddleware, caplog: pytest.LogCaptureFixture
    ) -> None:
        """At DEBUG it does not survive a production log level, which is where it matters."""
        with caplog.at_level(logging.INFO, logger="loom.http.auth.middleware"):
            await AsgiRecorder().call(middleware, http_scope(**_REFUSED_CALL))

        assert caplog.records
        assert all(record.levelno >= logging.INFO for record in caplog.records)

    async def test_a_refusal_logs_the_event_and_the_method(
        self, middleware: AuthenticationMiddleware, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A refusal names what was attempted by its method, never the raw path or the client."""
        with caplog.at_level(logging.INFO, logger="loom.http.auth.middleware"):
            await AsgiRecorder().call(middleware, http_scope(**_REFUSED_CALL))

        (record,) = caplog.records
        assert record.msg == HttpEvent.AUTHENTICATION_REFUSED
        assert getattr(record, LogField.HTTP_REQUEST_METHOD) == "GET"

    async def test_the_log_never_carries_the_credential(
        self, middleware: AuthenticationMiddleware, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A log that holds the bearer token turns log access into API access."""
        token = "eyJhbGciOiJFZERTQSJ9.c3VwZXItc2VjcmV0.c2lnbmF0dXJl"
        with caplog.at_level(logging.DEBUG, logger="loom.http.auth.middleware"):
            headers = [(b"authorization", f"Bearer {token}".encode())]
            await AsgiRecorder().call(middleware, http_scope(**_REFUSED_CALL, headers=headers))

        assert token not in caplog.text
        assert "c3VwZXItc2VjcmV0" not in caplog.text

    async def test_an_accepted_request_is_not_logged_as_a_refusal(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Otherwise the signal drowns: every request would look like a refusal."""
        identity = make(Identity, subject="a@b.c", roles=("r",))
        accepted = AuthenticationMiddleware(
            RecordingApp(), authenticator=AcceptingAuthenticator(identity)
        )

        with caplog.at_level(logging.INFO, logger="loom.http.auth.middleware"):
            await AsgiRecorder().call(accepted, http_scope(**_REFUSED_CALL))

        assert not caplog.records

    async def test_an_excluded_path_is_not_logged(self, caplog: pytest.LogCaptureFixture) -> None:
        excluded = AuthenticationMiddleware(
            RecordingApp(), authenticator=RefusingAuthenticator(), exclude_paths=("/health",)
        )

        with caplog.at_level(logging.INFO, logger="loom.http.auth.middleware"):
            await AsgiRecorder().call(excluded, http_scope(path="/health"))

        assert not caplog.records

    async def test_a_client_without_an_address_still_logs(
        self, middleware: AuthenticationMiddleware, caplog: pytest.LogCaptureFixture
    ) -> None:
        """ASGI allows `client` to be absent; a missing address must not lose the event."""
        with caplog.at_level(logging.INFO, logger="loom.http.auth.middleware"):
            await AsgiRecorder().call(
                middleware, http_scope(path="/v1/catalog/search", client=None)
            )

        assert caplog.records
