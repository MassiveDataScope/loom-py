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

from dataclasses import replace
from typing import Any

import pytest
from fastapi.testclient import TestClient

from loom.core.identity import Identity
from loom.core.log_names import LogField
from loom.core.observability.observability import Observability
from loom.core.stores.event import StoresKey
from loom.http.auth.jwt import JwtAuthenticator
from loom.http.event import HttpEvent, HttpKey
from loom.testing import make
from loom.testing.jwt_auth import TEST_AUDIENCE
from tests.helpers.asgi import FixedIdentityMiddleware
from tests.helpers.authenticators import ROLES_HEADER, SUBJECT_HEADER, HeaderAuthenticator
from tests.helpers.loggers import CapturedLog
from tests.helpers.sql import DEFAULT_ROLES, READER_ROLE, SALES_ROLE, FakeSqlExecutor
from tests.unit.http.doubles import ROLES_CLAIM, SignToken
from tests.unit.http.fastapi.doubles import RecordingLifecycleObserver
from tests.unit.http.fastapi.sql.doubles import (
    SELECT_ONE,
    SQL_PATH,
    AuthenticatedClient,
    PostSql,
    RolesApp,
    RolesClient,
)

ROLE_FORBIDDEN = "role_admin_evil"
_USER = make(Identity, subject="user-1", mechanism="test")


class TestMissingOrEmptyRolesAreDenied:
    def test_denies_when_the_request_carries_no_identity(
        self, roles_app: RolesApp, post_sql: PostSql
    ) -> None:
        """No identity in the request context means no caller: 403, nothing executed."""
        executor = FakeSqlExecutor()
        response = post_sql(TestClient(roles_app(executor), raise_server_exceptions=False))
        assert (response.status_code, executor.calls) == (403, [])

    def test_denies_an_anonymous_identity(
        self, roles_client: RolesClient, post_sql: PostSql
    ) -> None:
        """The anonymous identity authorizes nothing; it is not a caller."""
        executor = FakeSqlExecutor()
        response = post_sql(roles_client(executor, identity=replace(_USER, subject="")))
        assert (response.status_code, executor.calls) == (403, [])

    def test_denies_when_the_identity_holds_no_role(
        self, roles_client: RolesClient, post_sql: PostSql
    ) -> None:
        """An authenticated caller without roles is not an implicit 'everything'."""
        executor = FakeSqlExecutor()
        response = post_sql(roles_client(executor, identity=replace(_USER, roles=())))
        assert (response.status_code, executor.calls) == (403, [])

    def test_denies_with_the_standard_error_body(
        self, roles_app: RolesApp, post_sql: PostSql
    ) -> None:
        """Denials reuse the framework error body so callers get code + trace_id."""
        client = TestClient(roles_app(FakeSqlExecutor()), raise_server_exceptions=False)
        detail = post_sql(client).json()["detail"]
        assert (detail["code"], "trace_id" in detail) == ("forbidden", True)


class TestRoleAllowlistIntersection:
    def test_accepts_a_single_role_identity(
        self, roles_client: RolesClient, post_sql: PostSql
    ) -> None:
        """One role is the degenerate case of the same contract."""
        executor = FakeSqlExecutor()
        response = post_sql(roles_client(executor, identity=replace(_USER, roles=(READER_ROLE,))))
        assert (response.status_code, executor.calls[0].options.roles) == (200, (READER_ROLE,))

    def test_intersects_the_identity_roles_with_the_connection_allowlist(
        self, roles_client: RolesClient, post_sql: PostSql
    ) -> None:
        """A held role outside ``allowed_roles`` is dropped, the rest still runs."""
        executor = FakeSqlExecutor()
        response = post_sql(
            roles_client(executor, identity=replace(_USER, roles=(READER_ROLE, ROLE_FORBIDDEN)))
        )
        assert (response.status_code, executor.calls[0].options.roles) == (200, (READER_ROLE,))

    def test_denies_when_no_held_role_survives_the_allowlist(
        self, roles_client: RolesClient, post_sql: PostSql
    ) -> None:
        """An empty intersection is a denial, never a fallback."""
        executor = FakeSqlExecutor()
        response = post_sql(
            roles_client(executor, identity=replace(_USER, roles=(ROLE_FORBIDDEN,)))
        )
        assert (response.status_code, executor.calls) == (403, [])

    def test_default_role_never_replaces_the_identity_intersection(
        self, roles_client: RolesClient, post_sql: PostSql
    ) -> None:
        """``default_role`` is not a fallback once roles are bound to the identity."""
        executor = FakeSqlExecutor()
        client = roles_client(
            executor, identity=replace(_USER, roles=(ROLE_FORBIDDEN,)), default_role=READER_ROLE
        )
        response = post_sql(client)
        assert (response.status_code, executor.calls) == (403, [])

    def test_a_missing_identity_does_not_fall_back_to_the_default_role(
        self, roles_client: RolesClient, post_sql: PostSql
    ) -> None:
        """Without an identity the query never runs with ``default_role`` either."""
        executor = FakeSqlExecutor()
        response = post_sql(roles_client(executor, identity=None, default_role=READER_ROLE))
        assert (response.status_code, executor.calls) == (403, [])


class TestBodyNarrowsAuthorizedRoles:
    def test_applies_every_authorized_role_when_the_body_asks_for_none(
        self, roles_client: RolesClient, post_sql: PostSql
    ) -> None:
        """Without ``roles`` in the body the query runs with the union of the identity's."""
        executor = FakeSqlExecutor()
        response = post_sql(roles_client(executor, identity=replace(_USER, roles=DEFAULT_ROLES)))
        assert (response.status_code, executor.calls[0].options.roles) == (
            200,
            DEFAULT_ROLES,
        )

    def test_body_narrows_the_authorized_roles(
        self, roles_client: RolesClient, post_sql: PostSql
    ) -> None:
        """A body subset restricts the query to exactly those roles."""
        executor = FakeSqlExecutor()
        client = roles_client(executor, identity=replace(_USER, roles=DEFAULT_ROLES))
        response = post_sql(client, roles=[SALES_ROLE])
        assert (response.status_code, executor.calls[0].options.roles) == (200, (SALES_ROLE,))

    def test_body_cannot_request_a_role_the_identity_does_not_hold(
        self, roles_client: RolesClient, post_sql: PostSql
    ) -> None:
        """An allowlisted role the caller does not hold is still refused: no widening."""
        executor = FakeSqlExecutor()
        client = roles_client(executor, identity=replace(_USER, roles=(READER_ROLE,)))
        response = post_sql(client, roles=[SALES_ROLE])
        assert (response.status_code, executor.calls) == (403, [])

    def test_body_cannot_request_a_role_outside_the_allowlist(
        self, roles_client: RolesClient, post_sql: PostSql
    ) -> None:
        """The allowlist stays the last barrier even for a held role."""
        executor = FakeSqlExecutor()
        client = roles_client(
            executor, identity=replace(_USER, roles=(READER_ROLE, ROLE_FORBIDDEN))
        )
        response = post_sql(client, roles=[ROLE_FORBIDDEN])
        assert (response.status_code, executor.calls) == (403, [])

    def test_empty_body_roles_behave_like_an_absent_field(
        self, roles_client: RolesClient, post_sql: PostSql
    ) -> None:
        """``roles: []`` narrows to nothing, so it is read as 'no narrowing'."""
        executor = FakeSqlExecutor()
        client = roles_client(executor, identity=replace(_USER, roles=DEFAULT_ROLES))
        response = post_sql(client, roles=[])
        assert (response.status_code, executor.calls[0].options.roles) == (
            200,
            DEFAULT_ROLES,
        )

    def test_singular_role_field_is_rejected_by_the_schema(
        self, roles_client: RolesClient, post_sql: PostSql
    ) -> None:
        """The body field is ``roles``; the removed singular ``role`` no longer decides."""
        executor = FakeSqlExecutor()
        client = roles_client(executor, identity=replace(_USER, roles=DEFAULT_ROLES))
        response = post_sql(client, role=SALES_ROLE)
        assert (response.status_code, executor.calls) == (422, [])


class TestRolesFromAVerifiedToken:
    def test_roles_flow_from_a_real_verified_token(
        self,
        authenticated_client: AuthenticatedClient,
        jwt_authenticator: JwtAuthenticator,
        sign: SignToken,
    ) -> None:
        """The whole chain: signed token → verified identity → effective roles."""
        executor = FakeSqlExecutor()
        token = sign(aud=TEST_AUDIENCE, **{ROLES_CLAIM: list(DEFAULT_ROLES)})
        response = authenticated_client(executor, jwt_authenticator).post(
            SQL_PATH, json=SELECT_ONE, headers={"Authorization": f"Bearer {token}"}
        )
        assert (response.status_code, executor.calls[0].options.roles) == (
            200,
            DEFAULT_ROLES,
        )

    def test_a_malformed_roles_claim_is_refused_end_to_end(
        self,
        authenticated_client: AuthenticatedClient,
        jwt_authenticator: JwtAuthenticator,
        sign: SignToken,
    ) -> None:
        """A claim that is not a string or a list of strings authorizes nothing."""
        executor = FakeSqlExecutor()
        token = sign(aud=TEST_AUDIENCE, **{ROLES_CLAIM: [READER_ROLE, 7]})
        response = authenticated_client(executor, jwt_authenticator).post(
            SQL_PATH, json=SELECT_ONE, headers={"Authorization": f"Bearer {token}"}
        )
        assert (response.status_code, executor.calls) == (403, [])

    def test_unauthenticated_request_never_reaches_the_endpoint(
        self,
        authenticated_client: AuthenticatedClient,
        jwt_authenticator: JwtAuthenticator,
        post_sql: PostSql,
    ) -> None:
        """Without a token the middleware answers 401 before any role resolution."""
        executor = FakeSqlExecutor()
        response = post_sql(authenticated_client(executor, jwt_authenticator))
        assert (response.status_code, executor.calls) == (401, [])


class TestNonJwtMechanismDerivesRoles:
    def test_a_non_jwt_mechanism_derives_the_same_roles(
        self, authenticated_client: AuthenticatedClient
    ) -> None:
        """Agnosticism: swapping the mechanism changes no rule and no SQL config."""
        executor = FakeSqlExecutor()
        response = authenticated_client(executor, HeaderAuthenticator()).post(
            SQL_PATH,
            json=SELECT_ONE,
            headers={SUBJECT_HEADER: "user-1", ROLES_HEADER: f"{READER_ROLE},{ROLE_FORBIDDEN}"},
        )
        assert (response.status_code, executor.calls[0].options.roles) == (200, (READER_ROLE,))

    def test_a_non_jwt_mechanism_narrows_through_the_body_too(
        self, authenticated_client: AuthenticatedClient
    ) -> None:
        """The body rule is the endpoint's, not the mechanism's: it holds for both."""
        executor = FakeSqlExecutor()
        response = authenticated_client(executor, HeaderAuthenticator()).post(
            SQL_PATH,
            json={**SELECT_ONE, "roles": [SALES_ROLE]},
            headers={SUBJECT_HEADER: "user-1", ROLES_HEADER: f"{READER_ROLE},{SALES_ROLE}"},
        )
        assert (response.status_code, executor.calls[0].options.roles) == (200, (SALES_ROLE,))

    def test_a_non_jwt_mechanism_refuses_an_unknown_caller(
        self, authenticated_client: AuthenticatedClient, post_sql: PostSql
    ) -> None:
        """The refusal path is the mechanism's, the 401 shape is the framework's."""
        executor = FakeSqlExecutor()
        response = post_sql(authenticated_client(executor, HeaderAuthenticator()))
        assert (response.status_code, executor.calls) == (401, [])

    def test_span_labels_a_role_requested_twice_once(
        self, roles_client: RolesClient, post_sql: PostSql
    ) -> None:
        """Repeated body roles narrow to one, and the query runs and is labelled with it."""
        observer = RecordingLifecycleObserver()
        client = roles_client(
            FakeSqlExecutor(),
            identity=replace(_USER, roles=DEFAULT_ROLES),
            observability=Observability([observer]),
        )

        response = post_sql(client, roles=[SALES_ROLE, SALES_ROLE])

        assert (response.status_code, observer.events[0].meta["roles"]) == (200, SALES_ROLE)

    def test_span_labels_the_effective_roles_and_the_mechanism_never_the_subject(
        self, roles_client: RolesClient, post_sql: PostSql
    ) -> None:
        """The span states how the query ran and with which privileges, never who ran it."""
        observer = RecordingLifecycleObserver()
        client = roles_client(
            FakeSqlExecutor(),
            identity=replace(_USER, roles=DEFAULT_ROLES, subject="user-42"),
            observability=Observability([observer]),
        )

        response = post_sql(client, roles=[SALES_ROLE])

        assert response.status_code == 200
        meta = observer.events[0].meta
        assert (meta["roles"], meta["mechanism"], "subject" in meta) == (SALES_ROLE, "test", False)


class TestMountNotice:
    @pytest.mark.parametrize(
        ("connection", "roles_bound"),
        [({}, True), ({"allowed_roles": (), "default_role": READER_ROLE}, False)],
        ids=["roles-bound", "shared-role"],
    )
    def test_the_mount_warns_whether_the_caller_roles_bind_the_connection(
        self,
        caplog: pytest.LogCaptureFixture,
        connection: dict[str, Any],
        roles_bound: bool,
        roles_app: RolesApp,
    ) -> None:
        """A shared role serves every caller with the same privileges; the notice says so."""
        roles_app(FakeSqlExecutor(), **connection)

        assert CapturedLog(caplog).named(HttpEvent.SQL_ENDPOINT_MOUNTED) == [
            {
                LogField.HTTP_ROUTE: SQL_PATH,
                StoresKey.CONNECTION: "analytics",
                HttpKey.ROLES_BOUND: roles_bound,
            }
        ]


class TestSingleRoleConnection:
    def test_a_single_role_connection_still_serves_under_a_role_binding_mechanism(
        self, roles_app: RolesApp, post_sql: PostSql
    ) -> None:
        """The mechanism is global, ``allowed_roles`` is per connection.

        Binding a connection with an empty allowlist would intersect against nothing
        and deny every request — a silent deployment trap for any application mixing
        a multi-role connection with a single-role one.
        """
        executor = FakeSqlExecutor()
        app = roles_app(executor, allowed_roles=(), default_role=READER_ROLE)
        app.add_middleware(FixedIdentityMiddleware, identity=replace(_USER, roles=(SALES_ROLE,)))
        client = TestClient(app, raise_server_exceptions=False)

        response = post_sql(client)

        assert (response.status_code, executor.calls[0].options.roles) == (200, (READER_ROLE,))

    def test_a_single_role_connection_still_rejects_caller_supplied_roles(
        self, roles_app: RolesApp, post_sql: PostSql
    ) -> None:
        """The empty allowlist stays the barrier: the body may not pick a role."""
        executor = FakeSqlExecutor()
        app = roles_app(executor, allowed_roles=(), default_role=READER_ROLE)
        app.add_middleware(FixedIdentityMiddleware, identity=replace(_USER, roles=(SALES_ROLE,)))
        client = TestClient(app, raise_server_exceptions=False)

        response = post_sql(client, roles=[SALES_ROLE])

        assert (response.status_code, executor.calls) == (403, [])

    def test_the_span_names_the_default_role_of_a_single_role_connection(
        self, roles_app: RolesApp, post_sql: PostSql
    ) -> None:
        """The audit label must state the privileges the query really ran with."""
        observer = RecordingLifecycleObserver()
        app = roles_app(
            FakeSqlExecutor(),
            observability=Observability([observer]),
            allowed_roles=(),
            default_role=READER_ROLE,
        )
        app.add_middleware(FixedIdentityMiddleware, identity=replace(_USER, roles=(SALES_ROLE,)))

        response = post_sql(TestClient(app, raise_server_exceptions=False))

        assert response.status_code == 200
        assert observer.events[0].meta["roles"] == READER_ROLE

    def test_a_request_refused_for_its_roles_opens_no_span(
        self, roles_app: RolesApp, post_sql: PostSql
    ) -> None:
        """The body roles are judged before the span: a refusal is not a query that ran."""
        observer = RecordingLifecycleObserver()
        app = roles_app(
            FakeSqlExecutor(),
            observability=Observability([observer]),
            allowed_roles=(),
            default_role=READER_ROLE,
        )
        app.add_middleware(FixedIdentityMiddleware, identity=replace(_USER, roles=(SALES_ROLE,)))

        response = post_sql(TestClient(app, raise_server_exceptions=False), roles=[SALES_ROLE])

        assert (response.status_code, observer.events) == (403, [])
