"""Identity-bound SQL role resolution at the REST edge (spec §4).

The effective roles of a query come from the VERIFIED identity, never from the
request body. The body may only narrow that set; the connection allowlist is
the last barrier. Every test here pins one leg of that invariant: identity and
body can only ever restrict, never widen.

The endpoint is mechanism-agnostic: the same rules must hold whether the caller
was authenticated by JWT or by anything else, which is why the suite runs the
whole chain twice — once through the real JWT mechanism and once through an
authenticator that has never heard of a token.
"""

from __future__ import annotations

import pathlib
import secrets
import tempfile
import time
from collections.abc import Callable
from typing import Any

import jwt as pyjwt
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from loom.core.identity import Identity, reset_identity, set_identity
from loom.core.log_names import LogField
from loom.core.observability.observability import Observability
from loom.core.stores.event import StoresKey
from loom.core.stores.sql.config import SqlConfig, SqlConnectionConfig, SqlEndpointConfig
from loom.core.stores.sql.service import SqlQueryService
from loom.http.auth.abc import RequestCredentials
from loom.http.auth.config import JwtAuthConfig
from loom.http.auth.jwt import JwtAuthenticator
from loom.http.auth.middleware import AuthenticationMiddleware
from loom.http.event import HttpEvent, HttpKey
from loom.http.fastapi.sql.endpoints import mount_sql_endpoints
from loom.testing import make
from tests.helpers.loggers import CapturedLog
from tests.unit.core.sql._fakes import FakeSqlExecutor
from tests.unit.http.fastapi.doubles import RecordingLifecycleObserver

ROLES_CLAIM = "loom_sql_roles"
ROLE_A = "role_viz_reader"
ROLE_B = "role_viz_sales"
ROLE_FORBIDDEN = "role_admin_evil"
SHARED_HS256 = secrets.token_urlsafe(32)
SECRET_PATH = str(pathlib.Path(tempfile.mkdtemp()) / "hs.key")
pathlib.Path(SECRET_PATH).write_text(SHARED_HS256)
AUDIENCE = "loom-api"
SUBJECT_HEADER = "x-subject"
ROLES_HEADER = "x-roles"
_SQL_PATH = "/sql/analytics"
_SELECT_ONE = {"sql": "SELECT 1"}


class _RoleAuthenticator:
    """Non-JWT mechanism: roles come from a plain header, verified elsewhere."""

    name = "test-headers"
    provides_roles = True

    async def authenticate(self, credentials: RequestCredentials) -> Identity | None:
        subject = credentials.header(SUBJECT_HEADER)
        if subject is None:
            return None
        raw = credentials.header(ROLES_HEADER) or ""
        roles = tuple(part for part in raw.split(",") if part)
        return Identity(subject=subject, roles=roles, mechanism=self.name)


class AcmeFixedIdentityMiddleware:
    """Publishes a fixed identity, standing in for any authentication mechanism."""

    def __init__(self, app: Any, *, identity: Identity | None) -> None:
        self._app = app
        self._identity = identity

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        if scope["type"] != "http" or self._identity is None:
            await self._app(scope, receive, send)
            return
        token = set_identity(self._identity)
        try:
            await self._app(scope, receive, send)
        finally:
            reset_identity(token)


def _app(
    executor: FakeSqlExecutor,
    *,
    runtime: Observability | None = None,
    **conn_overrides: Any,
) -> FastAPI:
    connection = make(
        SqlConnectionConfig,
        allowed_roles=(ROLE_A, ROLE_B),
        sql_endpoint=make(SqlEndpointConfig, enabled=True, auth="identity"),
        **conn_overrides,
    )
    config = make(SqlConfig, connections={"analytics": connection})
    app = FastAPI()
    mount_sql_endpoints(
        app,
        service=SqlQueryService(executors={"analytics": executor}, config=config),
        config=config,
        authenticator=_RoleAuthenticator(),
        observability=runtime,
    )
    return app


def _client(
    executor: FakeSqlExecutor,
    *,
    identity: Identity | None,
    runtime: Observability | None = None,
    **conn_overrides: Any,
) -> TestClient:
    app = _app(executor, runtime=runtime, **conn_overrides)
    app.add_middleware(AcmeFixedIdentityMiddleware, identity=identity)
    return TestClient(app, raise_server_exceptions=False)


def _post(client: TestClient, **body: Any) -> Any:
    payload: dict[str, Any] = dict(_SELECT_ONE)
    payload.update(body)
    return client.post(_SQL_PATH, json=payload)


def _identity(roles: tuple[str, ...], *, subject: str = "user-1") -> Identity:
    return Identity(subject=subject, roles=roles, mechanism="test")


# ---------------------------------------------------------------------------
# End to end through real authentication mechanisms
# ---------------------------------------------------------------------------


def _jwt_client(executor: FakeSqlExecutor) -> TestClient:
    app = _app(executor)
    app.add_middleware(
        AuthenticationMiddleware,
        authenticator=JwtAuthenticator(
            JwtAuthConfig(
                secret_path=SECRET_PATH,
                algorithms=("HS256",),
                audience=AUDIENCE,
                roles_claim=ROLES_CLAIM,
            )
        ),
    )
    return TestClient(app, raise_server_exceptions=False)


def _header_client(executor: FakeSqlExecutor) -> TestClient:
    app = _app(executor)
    app.add_middleware(AuthenticationMiddleware, authenticator=_RoleAuthenticator())
    return TestClient(app, raise_server_exceptions=False)


def _token(roles: Any, *, subject: str = "user-1") -> str:
    return pyjwt.encode(
        {
            "sub": subject,
            "aud": AUDIENCE,
            "exp": int(time.time()) + 3600,
            ROLES_CLAIM: roles,
        },
        SHARED_HS256,
        algorithm="HS256",
    )


# ---------------------------------------------------------------------------
# The binding is per connection, the mechanism is per application
# ---------------------------------------------------------------------------


def _single_role_app(
    executor: FakeSqlExecutor, observability: Observability | None = None
) -> FastAPI:
    """One single-role connection (empty allowlist + default_role) and a mechanism."""
    connection = make(
        SqlConnectionConfig,
        default_role=ROLE_A,
        sql_endpoint=make(SqlEndpointConfig, enabled=True, auth="identity"),
    )
    config = make(SqlConfig, connections={"analytics": connection})
    app = FastAPI()
    mount_sql_endpoints(
        app,
        service=SqlQueryService(executors={"analytics": executor}, config=config),
        config=config,
        authenticator=_RoleAuthenticator(),
        observability=observability,
    )
    return app


class TestMissingOrEmptyRolesAreDenied:
    def test_denies_when_the_request_carries_no_identity(
        self,
    ) -> None:
        """No identity in the request context means no caller: 403, nothing executed."""
        executor = FakeSqlExecutor()
        response = _post(_client(executor, identity=None))
        assert (response.status_code, executor.calls) == (403, [])

    def test_denies_an_anonymous_identity(
        self,
    ) -> None:
        """The anonymous identity authorizes nothing; it is not a caller."""
        executor = FakeSqlExecutor()
        response = _post(_client(executor, identity=Identity(subject="")))
        assert (response.status_code, executor.calls) == (403, [])

    def test_denies_when_the_identity_holds_no_role(
        self,
    ) -> None:
        """An authenticated caller without roles is not an implicit 'everything'."""
        executor = FakeSqlExecutor()
        response = _post(_client(executor, identity=_identity(())))
        assert (response.status_code, executor.calls) == (403, [])

    def test_denies_with_the_standard_error_body(
        self,
    ) -> None:
        """Denials reuse the framework error body so callers get code + trace_id."""
        detail = _post(_client(FakeSqlExecutor(), identity=None)).json()["detail"]
        assert (detail["code"], "trace_id" in detail) == ("forbidden", True)


class TestRoleAllowlistIntersection:
    def test_accepts_a_single_role_identity(
        self,
    ) -> None:
        """One role is the degenerate case of the same contract."""
        executor = FakeSqlExecutor()
        response = _post(_client(executor, identity=_identity((ROLE_A,))))
        assert (response.status_code, executor.calls[0].options.roles) == (200, (ROLE_A,))

    def test_intersects_the_identity_roles_with_the_connection_allowlist(
        self,
    ) -> None:
        """A held role outside ``allowed_roles`` is dropped, the rest still runs."""
        executor = FakeSqlExecutor()
        response = _post(_client(executor, identity=_identity((ROLE_A, ROLE_FORBIDDEN))))
        assert (response.status_code, executor.calls[0].options.roles) == (200, (ROLE_A,))

    def test_denies_when_no_held_role_survives_the_allowlist(
        self,
    ) -> None:
        """An empty intersection is a denial, never a fallback."""
        executor = FakeSqlExecutor()
        response = _post(_client(executor, identity=_identity((ROLE_FORBIDDEN,))))
        assert (response.status_code, executor.calls) == (403, [])

    def test_default_role_never_replaces_the_identity_intersection(
        self,
    ) -> None:
        """``default_role`` is not a fallback once roles are bound to the identity."""
        executor = FakeSqlExecutor()
        client = _client(executor, identity=_identity((ROLE_FORBIDDEN,)), default_role=ROLE_A)
        response = _post(client)
        assert (response.status_code, executor.calls) == (403, [])

    def test_a_missing_identity_does_not_fall_back_to_the_default_role(
        self,
    ) -> None:
        """Without an identity the query never runs with ``default_role`` either."""
        executor = FakeSqlExecutor()
        response = _post(_client(executor, identity=None, default_role=ROLE_A))
        assert (response.status_code, executor.calls) == (403, [])


class TestBodyNarrowsAuthorizedRoles:
    def test_applies_every_authorized_role_when_the_body_asks_for_none(
        self,
    ) -> None:
        """Without ``roles`` in the body the query runs with the union of the identity's."""
        executor = FakeSqlExecutor()
        response = _post(_client(executor, identity=_identity((ROLE_A, ROLE_B))))
        assert (response.status_code, executor.calls[0].options.roles) == (200, (ROLE_A, ROLE_B))

    def test_body_narrows_the_authorized_roles(
        self,
    ) -> None:
        """A body subset restricts the query to exactly those roles."""
        executor = FakeSqlExecutor()
        client = _client(executor, identity=_identity((ROLE_A, ROLE_B)))
        response = _post(client, roles=[ROLE_B])
        assert (response.status_code, executor.calls[0].options.roles) == (200, (ROLE_B,))

    def test_body_cannot_request_a_role_the_identity_does_not_hold(
        self,
    ) -> None:
        """An allowlisted role the caller does not hold is still refused: no widening."""
        executor = FakeSqlExecutor()
        client = _client(executor, identity=_identity((ROLE_A,)))
        response = _post(client, roles=[ROLE_B])
        assert (response.status_code, executor.calls) == (403, [])

    def test_body_cannot_request_a_role_outside_the_allowlist(
        self,
    ) -> None:
        """The allowlist stays the last barrier even for a held role."""
        executor = FakeSqlExecutor()
        client = _client(executor, identity=_identity((ROLE_A, ROLE_FORBIDDEN)))
        response = _post(client, roles=[ROLE_FORBIDDEN])
        assert (response.status_code, executor.calls) == (403, [])

    def test_empty_body_roles_behave_like_an_absent_field(
        self,
    ) -> None:
        """``roles: []`` narrows to nothing, so it is read as 'no narrowing'."""
        executor = FakeSqlExecutor()
        client = _client(executor, identity=_identity((ROLE_A, ROLE_B)))
        response = _post(client, roles=[])
        assert (response.status_code, executor.calls[0].options.roles) == (200, (ROLE_A, ROLE_B))

    def test_singular_role_field_is_rejected_by_the_schema(
        self,
    ) -> None:
        """The body field is ``roles``; the removed singular ``role`` no longer decides."""
        executor = FakeSqlExecutor()
        client = _client(executor, identity=_identity((ROLE_A, ROLE_B)))
        response = _post(client, role=ROLE_B)
        assert (response.status_code, executor.calls) == (422, [])


class TestRolesFromAVerifiedToken:
    def test_roles_flow_from_a_real_verified_token(
        self,
    ) -> None:
        """The whole chain: signed token → verified identity → effective roles."""
        executor = FakeSqlExecutor()
        response = _jwt_client(executor).post(
            _SQL_PATH,
            json=_SELECT_ONE,
            headers={"Authorization": f"Bearer {_token([ROLE_A, ROLE_B])}"},
        )
        assert (response.status_code, executor.calls[0].options.roles) == (200, (ROLE_A, ROLE_B))

    def test_a_malformed_roles_claim_is_refused_end_to_end(
        self,
    ) -> None:
        """A claim that is not a string or a list of strings authorizes nothing."""
        executor = FakeSqlExecutor()
        response = _jwt_client(executor).post(
            _SQL_PATH,
            json=_SELECT_ONE,
            headers={"Authorization": f"Bearer {_token([ROLE_A, 7])}"},
        )
        assert (response.status_code, executor.calls) == (403, [])

    def test_unauthenticated_request_never_reaches_the_endpoint(
        self,
    ) -> None:
        """Without a token the middleware answers 401 before any role resolution."""
        executor = FakeSqlExecutor()
        response = _jwt_client(executor).post(_SQL_PATH, json=_SELECT_ONE)
        assert (response.status_code, executor.calls) == (401, [])


class TestNonJwtMechanismDerivesRoles:
    def test_a_non_jwt_mechanism_derives_the_same_roles(
        self,
    ) -> None:
        """Agnosticism: swapping the mechanism changes no rule and no SQL config."""
        executor = FakeSqlExecutor()
        response = _header_client(executor).post(
            _SQL_PATH,
            json=_SELECT_ONE,
            headers={SUBJECT_HEADER: "user-1", ROLES_HEADER: f"{ROLE_A},{ROLE_FORBIDDEN}"},
        )
        assert (response.status_code, executor.calls[0].options.roles) == (200, (ROLE_A,))

    def test_a_non_jwt_mechanism_narrows_through_the_body_too(
        self,
    ) -> None:
        """The body rule is the endpoint's, not the mechanism's: it holds for both."""
        executor = FakeSqlExecutor()
        response = _header_client(executor).post(
            _SQL_PATH,
            json={**_SELECT_ONE, "roles": [ROLE_B]},
            headers={SUBJECT_HEADER: "user-1", ROLES_HEADER: f"{ROLE_A},{ROLE_B}"},
        )
        assert (response.status_code, executor.calls[0].options.roles) == (200, (ROLE_B,))

    def test_a_non_jwt_mechanism_refuses_an_unknown_caller(
        self,
    ) -> None:
        """The refusal path is the mechanism's, the 401 shape is the framework's."""
        executor = FakeSqlExecutor()
        response = _header_client(executor).post(_SQL_PATH, json=_SELECT_ONE)
        assert (response.status_code, executor.calls) == (401, [])

    def test_span_labels_a_role_requested_twice_once(self) -> None:
        """Repeated body roles narrow to one, and the query runs and is labelled with it."""
        observer = RecordingLifecycleObserver()
        client = _client(
            FakeSqlExecutor(),
            identity=_identity((ROLE_A, ROLE_B)),
            runtime=Observability([observer]),
        )

        response = _post(client, roles=[ROLE_B, ROLE_B])

        assert (response.status_code, observer.events[0].meta["roles"]) == (200, ROLE_B)

    def test_span_labels_the_effective_roles_and_the_mechanism_never_the_subject(
        self,
    ) -> None:
        """The span states how the query ran and with which privileges, never who ran it."""
        observer = RecordingLifecycleObserver()
        client = _client(
            FakeSqlExecutor(),
            identity=_identity((ROLE_A, ROLE_B), subject="user-42"),
            runtime=Observability([observer]),
        )

        response = _post(client, roles=[ROLE_B])

        assert response.status_code == 200
        meta = observer.events[0].meta
        assert (meta["roles"], meta["mechanism"], "subject" in meta) == (ROLE_B, "test", False)


class TestMountNotice:
    @pytest.mark.parametrize(
        ("build", "roles_bound"),
        [(_app, True), (_single_role_app, False)],
        ids=["roles-bound", "shared-role"],
    )
    def test_the_mount_warns_whether_the_caller_roles_bind_the_connection(
        self,
        caplog: pytest.LogCaptureFixture,
        build: Callable[[FakeSqlExecutor], FastAPI],
        roles_bound: bool,
    ) -> None:
        """A shared role serves every caller with the same privileges; the notice says so."""
        build(FakeSqlExecutor())

        assert CapturedLog(caplog).named(HttpEvent.SQL_ENDPOINT_MOUNTED) == [
            {
                LogField.HTTP_ROUTE: _SQL_PATH,
                StoresKey.CONNECTION: "analytics",
                HttpKey.ROLES_BOUND: roles_bound,
            }
        ]


class TestSingleRoleConnection:
    def test_a_single_role_connection_still_serves_under_a_role_binding_mechanism(
        self,
    ) -> None:
        """The mechanism is global, ``allowed_roles`` is per connection.

        Binding a connection with an empty allowlist would intersect against nothing
        and deny every request — a silent deployment trap for any application mixing
        a multi-role connection with a single-role one.
        """
        executor = FakeSqlExecutor()
        app = _single_role_app(executor)
        app.add_middleware(AcmeFixedIdentityMiddleware, identity=_identity((ROLE_B,)))
        client = TestClient(app, raise_server_exceptions=False)

        response = _post(client)

        assert (response.status_code, executor.calls[0].options.roles) == (200, (ROLE_A,))

    def test_a_single_role_connection_still_rejects_caller_supplied_roles(
        self,
    ) -> None:
        """The empty allowlist stays the barrier: the body may not pick a role."""
        executor = FakeSqlExecutor()
        app = _single_role_app(executor)
        app.add_middleware(AcmeFixedIdentityMiddleware, identity=_identity((ROLE_B,)))
        client = TestClient(app, raise_server_exceptions=False)

        response = _post(client, roles=[ROLE_B])

        assert (response.status_code, executor.calls) == (403, [])

    def test_the_span_names_the_default_role_of_a_single_role_connection(
        self,
    ) -> None:
        """The audit label must state the privileges the query really ran with."""
        observer = RecordingLifecycleObserver()
        app = _single_role_app(FakeSqlExecutor(), Observability([observer]))
        app.add_middleware(AcmeFixedIdentityMiddleware, identity=_identity((ROLE_B,)))

        response = _post(TestClient(app, raise_server_exceptions=False))

        assert response.status_code == 200
        assert observer.events[0].meta["roles"] == ROLE_A

    def test_a_request_refused_for_its_roles_opens_no_span(self) -> None:
        """The body roles are judged before the span: a refusal is not a query that ran."""
        observer = RecordingLifecycleObserver()
        app = _single_role_app(FakeSqlExecutor(), Observability([observer]))
        app.add_middleware(AcmeFixedIdentityMiddleware, identity=_identity((ROLE_B,)))

        response = _post(TestClient(app, raise_server_exceptions=False), roles=[ROLE_B])

        assert (response.status_code, observer.events) == (403, [])
