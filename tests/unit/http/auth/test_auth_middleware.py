"""The lazy caller the authentication middleware leaves, and the lock of a private route.

The middleware decides nothing: it leaves a :class:`RequestCaller` on every
HTTP request. A private route asks the lock, which verifies once and refuses
a request that verifies no one; a public route never asks the mechanism.
"""

from __future__ import annotations

import asyncio
import logging

import httpx
import pytest
from fastapi.testclient import TestClient

from loom.core.errors import SystemError, Unauthenticated
from loom.core.identity import ANONYMOUS, Identity
from loom.core.log_names import LogField
from loom.http._asgi import TraceIdMiddleware
from loom.http.auth.abc import Authenticator, RequestCredentials
from loom.http.auth.errors import AuthenticationUnavailable, InvalidCredentials
from loom.http.auth.middleware import AuthenticationMiddleware, RequestCaller
from loom.http.event import HttpEvent
from loom.http.fastapi.app import create_app
from loom.testing import make
from tests.helpers.asgi import TRACE_ID, AsgiRecorder, RecordingApp, http_scope
from tests.helpers.auth_installer import AuthInstaller
from tests.helpers.authenticators import (
    ROLES_HEADER,
    SUBJECT_HEADER,
    FailingAuthenticator,
    HeaderAuthenticator,
    RefusingAuthenticator,
)
from tests.helpers.composition import NO_DOCS, ProjectFactory
from tests.helpers.loggers import CapturedLog
from tests.unit.http.auth.doubles import (
    LOCKED_PATH,
    OPEN_PATH,
    OUTAGE,
    CallerOf,
    LockedGet,
    LockedRouteApp,
)
from tests.unit.http.doubles import AsgiClient

_SECRET_TOKEN = (b"authorization", b"Bearer secret-token")


class TestPrivateRouteLock:
    async def test_an_accepted_caller_reaches_the_route_with_their_identity(
        self, locked_route_app: LockedRouteApp, asgi_client: AsgiClient
    ) -> None:
        """The identity the authenticator returned is what the lock hands the route."""
        headers = {SUBJECT_HEADER: "alice", ROLES_HEADER: "reader"}

        async with asgi_client(locked_route_app(HeaderAuthenticator())) as client:
            response = await client.get(LOCKED_PATH, headers=headers)

        assert response.json() == {
            "subject": "alice",
            "roles": ["reader"],
            "mechanism": "test-header",
            "email": "alice@example.com",
        }

    def test_a_rejected_caller_never_reaches_the_route(
        self, refused_response: httpx.Response
    ) -> None:
        """``None`` from the authenticator is no caller, which a private route refuses."""
        assert refused_response.status_code == 401

    def test_the_401_carries_the_standard_error_body(
        self, refused_response: httpx.Response
    ) -> None:
        """Refusals reuse the framework body so clients get code and trace_id."""
        assert set(refused_response.json()["detail"]) == {"code", "message", "trace_id"}

    @pytest.mark.parametrize(
        ("headers", "challenge"),
        [
            pytest.param({}, HeaderAuthenticator.www_authenticate, id="no-credential"),
            pytest.param(
                {"authorization": "Bearer garbage"},
                HeaderAuthenticator.www_authenticate,
                id="unread-header-is-nothing",
            ),
            pytest.param(
                {SUBJECT_HEADER: " "},
                HeaderAuthenticator.www_authenticate,
                id="refused-credential",
            ),
        ],
    )
    async def test_the_401_carries_the_header_mechanisms_challenge(
        self,
        headers: dict[str, str],
        challenge: str,
        locked_route_app: LockedRouteApp,
        asgi_client: AsgiClient,
    ) -> None:
        async with asgi_client(locked_route_app(HeaderAuthenticator())) as client:
            response = await client.get(LOCKED_PATH, headers=headers)

        assert response.headers["www-authenticate"] == challenge

    async def test_the_401_body_is_the_standard_error_body(
        self, locked_route_app: LockedRouteApp, asgi_client: AsgiClient
    ) -> None:
        """The refusal answers with the body of every other HTTP error, trace id first."""
        app = locked_route_app(HeaderAuthenticator())
        app.add_middleware(TraceIdMiddleware)

        async with asgi_client(app) as client:
            response = await client.get(LOCKED_PATH, headers={"x-request-id": TRACE_ID})

        assert response.content == (
            b'{"detail":{"trace_id":"' + TRACE_ID.encode() + b'","code":"unauthenticated",'
            b'"message":"Authentication required: missing or invalid credentials."}}'
        )

    async def test_the_authenticator_receives_the_request_path(
        self, locked_route_app: LockedRouteApp, locked_get: LockedGet
    ) -> None:
        """A mechanism may scope itself per path, so it must see which one it is."""
        authenticator = HeaderAuthenticator()

        await locked_get(locked_route_app(authenticator), LOCKED_PATH, "alice")

        assert [credentials.path for credentials in authenticator.seen] == [LOCKED_PATH]

    async def test_callers_in_concurrent_requests_never_cross(
        self, locked_route_app: LockedRouteApp, asgi_client: AsgiClient
    ) -> None:
        """Two requests in flight must each keep their own identity."""
        app = locked_route_app(HeaderAuthenticator())

        async with asgi_client(app) as client:
            alice, bob = await asyncio.gather(
                client.get(LOCKED_PATH, headers={SUBJECT_HEADER: "alice"}),
                client.get(LOCKED_PATH, headers={SUBJECT_HEADER: "bob"}),
            )

        assert (alice.json()["subject"], bob.json()["subject"]) == ("alice", "bob")


class TestPublicRoute:
    async def test_a_public_route_ignores_the_credential(
        self, locked_route_app: LockedRouteApp, locked_get: LockedGet
    ) -> None:
        """QC7: a token sent to a public route neither identifies nor refuses the caller."""
        authenticator = HeaderAuthenticator()

        response = await locked_get(locked_route_app(authenticator), OPEN_PATH, "alice")

        assert (response.status_code, response.json(), authenticator.seen) == (
            200,
            {"subject": ""},
            [],
        )


class TestRequestCaller:
    async def test_the_authenticator_is_asked_once_however_many_readers_ask(
        self, caller_of: CallerOf
    ) -> None:
        """The answer is kept for the request, so a second reader costs nothing."""
        authenticator = HeaderAuthenticator()
        caller = caller_of(authenticator, (SUBJECT_HEADER.encode(), b"alice"))

        await caller.identity()
        await caller.identity_for(LOCKED_PATH, is_locked=True)

        assert len(authenticator.seen) == 1

    @pytest.mark.parametrize(
        "headers",
        [(), ((SUBJECT_HEADER.encode(), b" "),)],
        ids=["nothing-presented", "refused-credential"],
    )
    async def test_credentials_that_verify_no_one_are_anonymous(
        self, headers: tuple[tuple[bytes, bytes], ...], caller_of: CallerOf
    ) -> None:
        """Only a route refuses; asking the caller itself answers ``ANONYMOUS``."""
        assert await caller_of(HeaderAuthenticator(), *headers).identity() is ANONYMOUS

    async def test_an_open_route_asks_the_mechanism_and_runs_anonymous_without_a_credential(
        self, caller_of: CallerOf
    ) -> None:
        """The mechanism, not a header guess, says nothing was presented."""
        authenticator = HeaderAuthenticator()

        identity = await caller_of(authenticator).optional_identity(LOCKED_PATH)

        assert (identity, len(authenticator.seen)) == (ANONYMOUS, 1)

    async def test_an_open_route_refuses_a_credential_the_mechanism_refused(
        self, caller_of: CallerOf
    ) -> None:
        """RFC 6750: a client that sent a credential learns it failed, as on a private route."""
        caller = caller_of(HeaderAuthenticator(), (SUBJECT_HEADER.encode(), b" "))

        with pytest.raises(InvalidCredentials):
            await caller.optional_identity(LOCKED_PATH)

    async def test_without_the_middleware_the_caller_is_the_identity_acting(self) -> None:
        """No mechanism on the request: the lock reads what the transport installed."""
        caller = RequestCaller.from_scope(http_scope())

        with pytest.raises(Unauthenticated):
            await caller.identity_for(LOCKED_PATH, is_locked=True)

    async def test_non_http_scopes_are_passed_through_untouched(self) -> None:
        """Lifespan and websocket scopes carry no caller."""
        recording = RecordingApp()
        middleware = AuthenticationMiddleware(recording, authenticator=HeaderAuthenticator())

        await AsgiRecorder().call(middleware, {"type": "lifespan"})

        assert recording.scopes == [{"type": "lifespan"}]


class TestStatedCaller:
    @pytest.mark.parametrize(
        ("mechanism", "expected"),
        [
            (HeaderAuthenticator(), Identity("ada", roles=("buyer",), mechanism="test-header")),
            (RefusingAuthenticator(), Identity("ada", mechanism="never")),
        ],
        ids=["provides-roles", "provides-none"],
    )
    async def test_only_one_request_takes_it_with_the_roles_the_mechanism_provides(
        self, mechanism: Authenticator, expected: Identity
    ) -> None:
        """A second request, as one its code sends, is verified like any other."""
        served = RecordingApp()
        middleware = AuthenticationMiddleware(served, authenticator=mechanism)

        with AuthenticationMiddleware.stating(Identity("ada", roles=("buyer",))):
            await AsgiRecorder().call(middleware, http_scope())
            await AsgiRecorder().call(middleware, http_scope())

        callers = [await RequestCaller.from_scope(scope).identity() for scope in served.scopes]
        assert callers == [expected, ANONYMOUS]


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
        self, locked_route_app: LockedRouteApp, asgi_client: AsgiClient
    ) -> None:
        """Clients get the framework body, and operators the trace to correlate the outage."""
        app = locked_route_app(FailingAuthenticator(AuthenticationUnavailable(OUTAGE)))
        app.add_middleware(TraceIdMiddleware)

        async with asgi_client(app) as client:
            response = await client.get(LOCKED_PATH, headers={"x-request-id": TRACE_ID})

        assert response.json() == {
            "detail": {
                "code": "service_unavailable",
                "message": "The service is temporarily unavailable",
                "trace_id": TRACE_ID,
            }
        }

    def test_create_app_answers_an_outage_with_503_and_the_trace_id(
        self, fixture_project: ProjectFactory, auth_installer: AuthInstaller
    ) -> None:
        """Through the real middleware stack the 503 still carries the request's trace."""
        rest = {**NO_DOCS, "auth": {"custom": True}}
        authenticator = FailingAuthenticator(AuthenticationUnavailable(OUTAGE))
        path = fixture_project(rest=rest, packages=(auth_installer.package(authenticator),))
        app = create_app(path)

        with TestClient(app) as client:
            response = client.get("/ping/", headers={"x-request-id": TRACE_ID})

        assert (response.status_code, response.json()["detail"]["trace_id"]) == (503, TRACE_ID)

    async def test_the_outage_is_kept_for_every_later_reader(
        self, auth_log: CapturedLog, caller_of: CallerOf
    ) -> None:
        """A second reader gets the same outage without asking the mechanism again."""
        caller = caller_of(FailingAuthenticator(AuthenticationUnavailable(OUTAGE)))

        with pytest.raises(AuthenticationUnavailable, match=OUTAGE) as first:
            await caller.identity()
        with pytest.raises(AuthenticationUnavailable) as second:
            await caller.identity()

        assert (second.value is first.value, len(auth_log.entries)) == (True, 1)

    async def test_an_open_route_answers_an_outage_like_a_private_one(
        self, auth_log: CapturedLog, caller_of: CallerOf
    ) -> None:
        """An open route asks the mechanism too, so an outage is its ``503``, logged once."""
        caller = caller_of(FailingAuthenticator(AuthenticationUnavailable(OUTAGE)))

        with pytest.raises(AuthenticationUnavailable):
            await caller.optional_identity(LOCKED_PATH)

        assert auth_log.levels(HttpEvent.AUTHENTICATION_UNAVAILABLE) == [logging.WARNING]

    async def test_an_unavailable_mechanism_is_logged_as_a_warning_with_its_cause(
        self, auth_log: CapturedLog, caller_of: CallerOf
    ) -> None:
        """The response hides the reason, so the log is the only place it survives.

        An outage of a dependency is not a bug of this service: ``WARNING``, not ``ERROR``.
        """
        caller = caller_of(FailingAuthenticator(AuthenticationUnavailable(OUTAGE)))

        with pytest.raises(AuthenticationUnavailable):
            await caller.identity_for(LOCKED_PATH, is_locked=True)

        assert auth_log.entries == [
            (
                HttpEvent.AUTHENTICATION_UNAVAILABLE,
                logging.WARNING,
                {LogField.HTTP_REQUEST_METHOD: "GET"},
                OUTAGE,
            )
        ]

    async def test_the_outage_log_never_carries_the_credential(
        self, auth_log: CapturedLog, caller_of: CallerOf
    ) -> None:
        """A log that holds the bearer token turns log access into API access."""
        caller = caller_of(FailingAuthenticator(AuthenticationUnavailable(OUTAGE)), _SECRET_TOKEN)

        with pytest.raises(AuthenticationUnavailable):
            await caller.identity()

        assert "secret-token" not in auth_log.rendered_text + auth_log.exception_text

    @pytest.mark.parametrize(
        "error",
        [RuntimeError("authenticator bug"), SystemError("database down")],
        ids=["bug", "loom-system-error"],
    )
    async def test_any_other_authenticator_error_still_propagates(
        self, error: Exception, caller_of: CallerOf
    ) -> None:
        """Only the declared outage is mapped, keyed on its type, not on loom's hierarchy."""
        caller = caller_of(FailingAuthenticator(error))

        with pytest.raises(type(error), match=str(error)):
            await caller.identity()

    async def test_any_other_authenticator_error_still_answers_500(
        self, locked_route_app: LockedRouteApp, locked_get: LockedGet
    ) -> None:
        """Behind the server error middleware an undeclared failure stays a 500."""
        app = locked_route_app(FailingAuthenticator(RuntimeError("bug")))

        response = await locked_get(app, LOCKED_PATH)

        assert response.status_code == 500
