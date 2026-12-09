"""The mechanism-agnostic authentication middleware.

The middleware knows nothing about tokens: it asks an :class:`Authenticator`
for an identity, refuses the request when it gets none, and guarantees the
identity is torn down afterwards — including when the handler raises, because
a worker task that inherits the previous caller is the leak this design exists
to prevent.
"""

from __future__ import annotations

import asyncio
import logging

import httpx
import pytest
from fastapi.testclient import TestClient

from loom.core.errors import SystemError
from loom.core.identity import current_identity
from loom.core.log_names import LogField
from loom.http.asgi import TraceIdMiddleware
from loom.http.auth.abc import RequestCredentials
from loom.http.auth.errors import AuthenticationUnavailable
from loom.http.auth.middleware import AuthenticationMiddleware
from loom.http.event import HttpEvent
from loom.http.fastapi.app import create_app
from loom.testing import make
from tests.helpers.asgi import TRACE_ID, AsgiRecorder, RecordingApp
from tests.helpers.authenticators import (
    ROLES_HEADER,
    SUBJECT_HEADER,
    FailingAuthenticator,
    HeaderAuthenticator,
)
from tests.helpers.composition import NO_DOCS, ProjectFactory
from tests.helpers.loggers import CapturedLog
from tests.unit.http.auth.doubles import (
    GUARDED_PATH,
    OPEN_PATH,
    OUTAGE,
    GuardedApp,
    GuardedCall,
    GuardedGet,
)
from tests.unit.http.doubles import AsgiClient


class TestHeaderAuthentication:
    async def test_an_accepted_caller_reaches_the_route_with_their_identity(
        self, guarded_app: GuardedApp, asgi_client: AsgiClient
    ) -> None:
        """The identity the authenticator returned is what the request context carries."""
        headers = {SUBJECT_HEADER: "alice", ROLES_HEADER: "reader"}

        async with asgi_client(guarded_app(HeaderAuthenticator())) as client:
            response = await client.get(GUARDED_PATH, headers=headers)

        assert response.json() == {
            "subject": "alice",
            "roles": ["reader"],
            "mechanism": "test-header",
            "email": "alice@example.com",
        }

    def test_a_rejected_caller_never_reaches_the_route(
        self, refused_response: httpx.Response
    ) -> None:
        """``None`` from the authenticator is a refusal, whatever the mechanism."""
        assert refused_response.status_code == 401

    def test_the_401_carries_the_standard_error_body(
        self, refused_response: httpx.Response
    ) -> None:
        """Refusals reuse the framework body so clients get code and trace_id."""
        assert set(refused_response.json()["detail"]) == {"code", "message", "trace_id"}

    def test_the_401_carries_the_authentication_challenge(
        self, refused_response: httpx.Response
    ) -> None:
        """RFC 9110 §11.6.1: a 401 must tell the client how to authenticate."""
        assert refused_response.headers["www-authenticate"] == "Bearer"

    async def test_excluded_paths_bypass_authentication(
        self, guarded_app: GuardedApp, guarded_get: GuardedGet
    ) -> None:
        """Excluded paths are served without an identity, never with a forged one."""
        app = guarded_app(HeaderAuthenticator(), exclude_paths=(OPEN_PATH,))

        response = await guarded_get(app, OPEN_PATH)

        assert (response.status_code, response.json()) == (200, {"subject": ""})

    async def test_an_excluded_path_does_not_reach_the_authenticator(
        self, guarded_app: GuardedApp, guarded_get: GuardedGet
    ) -> None:
        """Bypass means bypass: the mechanism is not consulted at all."""
        authenticator = HeaderAuthenticator()

        await guarded_get(guarded_app(authenticator, exclude_paths=(OPEN_PATH,)), OPEN_PATH)

        assert authenticator.seen == []

    async def test_the_authenticator_receives_the_request_path(
        self, guarded_app: GuardedApp, guarded_get: GuardedGet
    ) -> None:
        """A mechanism may scope itself per path, so it must see which one it is."""
        authenticator = HeaderAuthenticator()

        await guarded_get(guarded_app(authenticator), GUARDED_PATH, "alice")

        assert [credentials.path for credentials in authenticator.seen] == [GUARDED_PATH]

    async def test_the_identity_is_reset_even_when_the_handler_raises(
        self, guarded_app: GuardedApp, asgi_client: AsgiClient
    ) -> None:
        """Without the ``finally`` a reused task would inherit the previous caller."""
        app = guarded_app(HeaderAuthenticator())

        async with asgi_client(app, raise_app_exceptions=False) as client:
            await client.get("/boom", headers={SUBJECT_HEADER: "alice"})

        assert current_identity().subject == ""

    async def test_the_handler_exception_is_not_swallowed(
        self, guarded_app: GuardedApp, asgi_client: AsgiClient
    ) -> None:
        """Resetting the identity must not turn a crash into a silent success."""
        app = guarded_app(HeaderAuthenticator())

        async with asgi_client(app) as client:
            with pytest.raises(RuntimeError, match="handler exploded"):
                await client.get("/boom", headers={SUBJECT_HEADER: "alice"})

    async def test_concurrent_callers_never_cross(
        self, guarded_app: GuardedApp, asgi_client: AsgiClient
    ) -> None:
        """Two requests in flight must each keep their own identity."""
        app = guarded_app(HeaderAuthenticator())

        async with asgi_client(app, raise_app_exceptions=False) as client:
            alice, bob = await asyncio.gather(
                client.get(GUARDED_PATH, headers={SUBJECT_HEADER: "alice"}),
                client.get(GUARDED_PATH, headers={SUBJECT_HEADER: "bob"}),
            )

        assert (alice.json()["subject"], bob.json()["subject"]) == ("alice", "bob")

    async def test_non_http_scopes_are_passed_through_untouched(self) -> None:
        """Lifespan and websocket scopes carry no credentials to authenticate."""
        middleware = AuthenticationMiddleware(RecordingApp(), authenticator=HeaderAuthenticator())

        sent = await AsgiRecorder().call(middleware, {"type": "lifespan"})

        assert sent == [{"type": "http.response.start", "status": 200, "headers": []}]

    async def test_the_401_response_is_byte_for_byte_unchanged(
        self, guarded_call: GuardedCall
    ) -> None:
        """The refusal's wire format is a contract clients already depend on."""
        recorder = await guarded_call(HeaderAuthenticator())

        assert recorder.sent == [
            {
                "type": "http.response.start",
                "status": 401,
                "headers": [
                    (b"content-type", b"application/json"),
                    (b"content-length", b"130"),
                    (b"www-authenticate", b"Bearer"),
                ],
            },
            {
                "type": "http.response.body",
                "body": (
                    b'{"detail":{"code":"unauthenticated",'
                    b'"message":"Authentication required: missing or invalid credentials.",'
                    b'"trace_id":"trace-0001"}}'
                ),
            },
        ]


class TestRequestCredentials:
    @pytest.mark.parametrize(
        ("name", "value"),
        [("AuThOrIzAtIoN", "Bearer x"), ("x-absent", None)],
        ids=["case-insensitive", "absent-is-none"],
    )
    def test_a_header_is_read_by_its_name_in_any_case(self, name: str, value: str | None) -> None:
        """HTTP header names are case-insensitive; a missing one is ``None``, never ``""``."""
        credentials = make(RequestCredentials, headers={"authorization": "Bearer x"}, path="/")

        assert credentials.header(name) == value


class TestAuthenticatorOutage:
    def test_an_unavailable_mechanism_answers_503(self, outage_response: httpx.Response) -> None:
        """An outage is neither a refusal (401) nor a bug (500)."""
        assert outage_response.status_code == 503

    def test_the_503_does_not_leak_the_mechanism_message(
        self, outage_response: httpx.Response
    ) -> None:
        """The reason is for the operator's log, never for the caller."""
        assert "idp.internal" not in outage_response.text

    def test_the_503_carries_no_authentication_challenge(
        self, outage_response: httpx.Response
    ) -> None:
        """A challenge would invite the client to discard credentials that are still valid."""
        assert "www-authenticate" not in outage_response.headers

    async def test_the_503_carries_the_standard_error_body_with_the_trace_id(
        self, guarded_app: GuardedApp, asgi_client: AsgiClient
    ) -> None:
        """Clients get the framework body, and operators the trace to correlate the outage."""
        app = guarded_app(FailingAuthenticator(AuthenticationUnavailable(OUTAGE)))
        app.add_middleware(TraceIdMiddleware)

        async with asgi_client(app, raise_app_exceptions=False) as client:
            response = await client.get(GUARDED_PATH, headers={"x-request-id": TRACE_ID})

        assert response.json() == {
            "detail": {
                "code": "service_unavailable",
                "message": "Authentication is temporarily unavailable.",
                "trace_id": TRACE_ID,
            }
        }

    def test_create_app_answers_an_outage_with_503_and_the_trace_id(
        self, fixture_project: ProjectFactory
    ) -> None:
        """Through the real middleware stack the 503 still carries the request's trace."""
        rest = {**NO_DOCS, "auth": {"custom": True}}
        authenticator = FailingAuthenticator(AuthenticationUnavailable(OUTAGE))
        app = create_app(fixture_project(rest=rest), authenticator=authenticator)

        with TestClient(app) as client:
            response = client.get("/ping/", headers={"x-request-id": TRACE_ID})

        assert (response.status_code, response.json()["detail"]["trace_id"]) == (503, TRACE_ID)

    async def test_an_unavailable_mechanism_never_reaches_the_route(
        self, guarded_call: GuardedCall
    ) -> None:
        """No identity was verified, so the handler must not run."""
        recorder = await guarded_call(FailingAuthenticator(AuthenticationUnavailable(OUTAGE)))

        assert recorder.statuses == [503, None]

    async def test_an_unavailable_mechanism_is_logged_as_a_warning_with_its_cause(
        self, auth_log: CapturedLog, guarded_call: GuardedCall
    ) -> None:
        """The response hides the reason, so the log is the only place it survives.

        An outage of a dependency is not a bug of this service: ``WARNING``, not ``ERROR``.
        """
        await guarded_call(FailingAuthenticator(AuthenticationUnavailable(OUTAGE)))

        assert auth_log.entries == [
            (
                HttpEvent.AUTHENTICATION_UNAVAILABLE,
                logging.WARNING,
                {LogField.HTTP_REQUEST_METHOD: "GET"},
                OUTAGE,
            )
        ]

    async def test_the_outage_log_never_carries_the_credential(
        self, auth_log: CapturedLog, guarded_call: GuardedCall
    ) -> None:
        """A log that holds the bearer token turns log access into API access."""
        credential = (b"authorization", b"Bearer secret-token")

        await guarded_call(FailingAuthenticator(AuthenticationUnavailable(OUTAGE)), credential)

        assert "secret-token" not in auth_log.rendered_text + auth_log.exception_text

    @pytest.mark.parametrize(
        "error",
        [RuntimeError("authenticator bug"), SystemError("database down")],
        ids=["bug", "loom-system-error"],
    )
    async def test_any_other_authenticator_error_still_propagates(
        self, error: Exception, guarded_call: GuardedCall
    ) -> None:
        """Only the declared outage is mapped, keyed on its type, not on loom's hierarchy."""
        with pytest.raises(type(error), match=str(error)):
            await guarded_call(FailingAuthenticator(error))

    async def test_any_other_authenticator_error_still_answers_500(
        self, guarded_app: GuardedApp, guarded_get: GuardedGet
    ) -> None:
        """Behind the server error middleware an undeclared failure stays a 500."""
        app = guarded_app(FailingAuthenticator(RuntimeError("bug")))

        response = await guarded_get(app, GUARDED_PATH)

        assert response.status_code == 500
