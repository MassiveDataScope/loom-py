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

import pytest
from fastapi.testclient import TestClient

from loom.core.errors import SystemError
from loom.core.identity import current_identity
from loom.http.asgi import TraceIdMiddleware
from loom.http.auth.abc import RequestCredentials
from loom.http.auth.errors import AuthenticationUnavailable
from loom.http.auth.middleware import AuthenticationMiddleware
from loom.http.fastapi.app import create_app
from tests.helpers.asgi import TRACE_ID, AsgiRecorder, RecordingApp
from tests.helpers.authenticators import (
    ROLES_HEADER,
    SUBJECT_HEADER,
    FailingAuthenticator,
    HeaderAuthenticator,
)
from tests.helpers.composition import NO_DOCS, ProjectFactory
from tests.unit.http.auth.doubles import (
    GUARDED_PATH,
    OPEN_PATH,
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

    async def test_a_rejected_caller_never_reaches_the_route(
        self, guarded_app: GuardedApp, guarded_get: GuardedGet
    ) -> None:
        """``None`` from the authenticator is a refusal, whatever the mechanism."""
        response = await guarded_get(guarded_app(HeaderAuthenticator()), GUARDED_PATH)
        assert response.status_code == 401

    async def test_the_401_carries_the_standard_error_body(
        self, guarded_app: GuardedApp, guarded_get: GuardedGet
    ) -> None:
        """Refusals reuse the framework body so clients get code and trace_id."""
        detail = (await guarded_get(guarded_app(HeaderAuthenticator()), GUARDED_PATH)).json()[
            "detail"
        ]
        assert {"code", "message", "trace_id"} <= set(detail)

    async def test_the_401_carries_the_authentication_challenge(
        self, guarded_app: GuardedApp, guarded_get: GuardedGet
    ) -> None:
        """RFC 9110 §11.6.1: a 401 must tell the client how to authenticate."""
        response = await guarded_get(guarded_app(HeaderAuthenticator()), GUARDED_PATH)
        assert response.headers["www-authenticate"] == "Bearer"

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
        assert authenticator.seen[0].path == GUARDED_PATH

    async def test_header_lookup_is_case_insensitive(self) -> None:
        """HTTP header names are case-insensitive; credentials must not pretend otherwise."""
        credentials = RequestCredentials(headers={"authorization": "Bearer x"}, path="/")
        assert credentials.header("AuThOrIzAtIoN") == "Bearer x"

    async def test_absent_headers_read_as_none(self) -> None:
        """A missing header is ``None``, never an empty string to compare against."""
        credentials = RequestCredentials(headers={}, path="/")
        assert credentials.header("authorization") is None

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
        body = (
            b'{"detail":{"code":"unauthenticated",'
            b'"message":"Authentication required: missing or invalid credentials.",'
            b'"trace_id":"trace-0001"}}'
        )
        assert await guarded_call(HeaderAuthenticator()) == [
            {
                "type": "http.response.start",
                "status": 401,
                "headers": [
                    (b"content-type", b"application/json"),
                    (b"content-length", str(len(body)).encode("ascii")),
                    (b"www-authenticate", b"Bearer"),
                ],
            },
            {"type": "http.response.body", "body": body},
        ]


class TestAuthenticatorOutage:
    async def test_an_unavailable_mechanism_answers_503(
        self, guarded_app: GuardedApp, guarded_get: GuardedGet
    ) -> None:
        """An outage is neither a refusal (401) nor a bug (500)."""
        app = guarded_app(
            FailingAuthenticator(AuthenticationUnavailable("issuer keys unreachable"))
        )
        response = await guarded_get(app, GUARDED_PATH)
        assert response.status_code == 503

    async def test_the_503_carries_the_standard_error_body_with_the_trace_id(
        self, guarded_app: GuardedApp, asgi_client: AsgiClient
    ) -> None:
        """Clients get the framework body, and operators the trace to correlate the outage."""
        app = guarded_app(
            FailingAuthenticator(AuthenticationUnavailable("issuer keys unreachable"))
        )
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
        authenticator = FailingAuthenticator(AuthenticationUnavailable("issuer keys unreachable"))
        app = create_app(fixture_project(rest=rest), authenticator=authenticator)
        with TestClient(app) as client:
            response = client.get("/ping/", headers={"x-request-id": TRACE_ID})
        assert (response.status_code, response.json()["detail"]["trace_id"]) == (503, TRACE_ID)

    async def test_the_503_does_not_leak_the_mechanism_message(
        self, guarded_app: GuardedApp, guarded_get: GuardedGet
    ) -> None:
        """The reason is for the operator's log, never for the caller."""
        app = guarded_app(
            FailingAuthenticator(AuthenticationUnavailable("https://idp.internal/jwks"))
        )
        response = await guarded_get(app, GUARDED_PATH)
        assert "idp.internal" not in response.text

    async def test_the_503_carries_no_authentication_challenge(
        self, guarded_app: GuardedApp, guarded_get: GuardedGet
    ) -> None:
        """A challenge would invite the client to discard credentials that are still valid."""
        app = guarded_app(
            FailingAuthenticator(AuthenticationUnavailable("issuer keys unreachable"))
        )
        response = await guarded_get(app, GUARDED_PATH)
        assert "www-authenticate" not in response.headers

    async def test_an_unavailable_mechanism_never_reaches_the_route(
        self, guarded_call: GuardedCall
    ) -> None:
        """No identity was verified, so the handler must not run."""
        sent = await guarded_call(FailingAuthenticator(AuthenticationUnavailable("down")))
        assert [message.get("status") for message in sent] == [503, None]

    async def test_an_unavailable_mechanism_is_logged_with_its_cause(
        self, caplog: pytest.LogCaptureFixture, guarded_call: GuardedCall
    ) -> None:
        """The response hides the reason, so the log is the only place it survives."""
        error = AuthenticationUnavailable("issuer keys unreachable")
        with caplog.at_level(logging.WARNING, logger="loom.http.auth.middleware"):
            await guarded_call(FailingAuthenticator(error))
        assert [record.exc_info[1] for record in caplog.records if record.exc_info] == [error]

    async def test_an_unavailable_mechanism_is_logged_as_a_warning(
        self, caplog: pytest.LogCaptureFixture, guarded_call: GuardedCall
    ) -> None:
        """An outage of a dependency is not a bug of this service: ``WARNING``, not ``ERROR``."""
        with caplog.at_level(logging.DEBUG, logger="loom.http.auth.middleware"):
            await guarded_call(FailingAuthenticator(AuthenticationUnavailable("down")))
        assert [record.levelno for record in caplog.records] == [logging.WARNING]

    async def test_the_outage_log_never_carries_the_credential(
        self, caplog: pytest.LogCaptureFixture, guarded_call: GuardedCall
    ) -> None:
        """A log that holds the bearer token turns log access into API access."""
        credential = (b"authorization", b"Bearer secret-token")
        with caplog.at_level(logging.DEBUG, logger="loom.http.auth.middleware"):
            await guarded_call(FailingAuthenticator(AuthenticationUnavailable("down")), credential)
        assert "secret-token" not in caplog.text

    async def test_any_other_authenticator_error_still_propagates(
        self, guarded_call: GuardedCall
    ) -> None:
        """Only the declared outage is mapped; a bug keeps reaching the server error path."""
        authenticator = FailingAuthenticator(RuntimeError("authenticator bug"))
        with pytest.raises(RuntimeError, match="authenticator bug"):
            await guarded_call(authenticator)

    async def test_a_loom_system_error_from_the_authenticator_still_propagates(
        self, guarded_call: GuardedCall
    ) -> None:
        """The mapping keys on the declared type, not on the framework's error hierarchy."""
        authenticator = FailingAuthenticator(SystemError("database down"))
        with pytest.raises(SystemError, match="database down"):
            await guarded_call(authenticator)

    async def test_any_other_authenticator_error_still_answers_500(
        self, guarded_app: GuardedApp, guarded_get: GuardedGet
    ) -> None:
        """Behind the server error middleware an undeclared failure stays a 500."""
        response = await guarded_get(
            guarded_app(FailingAuthenticator(RuntimeError("bug"))), GUARDED_PATH
        )
        assert response.status_code == 500
