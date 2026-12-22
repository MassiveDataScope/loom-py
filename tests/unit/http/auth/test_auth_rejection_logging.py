"""A refused request has to leave a trace the operator can correlate.

The 401 body says nothing on purpose -- no oracle for whoever is probing -- but the
same silence in the server log means a stolen token being replayed, or someone
walking the endpoints, is invisible. The response and the log are different
audiences, and only the response has an attacker in it.
"""

from __future__ import annotations

import logging

import pytest

from loom.core.errors import Unauthenticated
from loom.core.identity import Identity
from loom.core.log_names import LogField
from loom.http.auth.abc import Authenticator
from loom.http.event import HttpEvent
from loom.testing import make
from tests.helpers.authenticators import AcceptingAuthenticator, RefusingAuthenticator
from tests.helpers.loggers import CapturedLog
from tests.unit.http.auth.doubles import CallerOf

_ROUTE = "/v1/catalog/{item_id}"

_REFUSAL = (
    HttpEvent.AUTHENTICATION_REFUSED,
    logging.INFO,
    {LogField.HTTP_REQUEST_METHOD: "GET", LogField.HTTP_ROUTE: _ROUTE},
    "",
)


class TestAuthRejectionLogging:
    async def test_a_refusal_logs_the_event_the_method_and_the_route_template_at_info(
        self, caller_of: CallerOf, auth_log: CapturedLog
    ) -> None:
        """At DEBUG it would not survive a production log level, which is where it matters.

        A refusal names what was attempted by its method and route template, never the
        raw path or the client.
        """
        caller = caller_of(RefusingAuthenticator())

        with pytest.raises(Unauthenticated):
            await caller.identity_for(_ROUTE, is_locked=True)

        assert auth_log.entries == [_REFUSAL]

    async def test_the_log_never_carries_the_credential(
        self, caller_of: CallerOf, auth_log: CapturedLog
    ) -> None:
        """A log that holds the bearer token turns log access into API access."""
        token = (b"authorization", b"Bearer eyJhbGciOiJFZERTQSJ9.c3VwZXItc2VjcmV0.c2lnbmF0dXJl")

        caller = caller_of(RefusingAuthenticator(), token)

        with pytest.raises(Unauthenticated):
            await caller.identity_for(_ROUTE, is_locked=True)

        assert "c3VwZXItc2VjcmV0" not in auth_log.rendered_text

    @pytest.mark.parametrize(
        ("authenticator", "is_locked"),
        [
            (AcceptingAuthenticator(make(Identity, subject="a@b.c", roles=("r",))), True),
            (RefusingAuthenticator(), False),
        ],
        ids=["accepted", "public-route"],
    )
    async def test_a_request_that_is_not_refused_is_not_logged(
        self,
        authenticator: Authenticator,
        is_locked: bool,
        caller_of: CallerOf,
        auth_log: CapturedLog,
    ) -> None:
        """Otherwise the signal drowns: every request would look like a refusal."""
        await caller_of(authenticator).identity_for(_ROUTE, is_locked=is_locked)

        assert auth_log.entries == []
