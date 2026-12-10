"""Identity-bound SQL role resolution at the REST edge (spec §4).

The effective roles of a query come from the VERIFIED identity, never from the
request body. The body may only narrow that set; the connection allowlist is
the last barrier. Every case here pins one leg of that invariant: identity and
body can only ever restrict, never widen.

The endpoint is mechanism-agnostic: the same rules must hold whether the caller
was authenticated by JWT or by anything else, which is why the suite runs the
whole chain twice — once through the real JWT mechanism and once through an
authenticator that has never heard of a token.
"""

from __future__ import annotations

from typing import Any

import pytest
from fastapi.testclient import TestClient

from loom.core.identity import ANONYMOUS, Identity
from loom.core.log_names import LogField
from loom.core.observability.observability import Observability
from loom.core.stores.event import StoresKey
from loom.http.auth.jwt import JwtAuthenticator
from loom.http.event import HttpEvent, HttpKey
from loom.testing import make
from loom.testing.jwt_auth import TEST_AUDIENCE
from tests.helpers.authenticators import ROLES_HEADER, SUBJECT_HEADER, HeaderAuthenticator
from tests.helpers.lifecycle import EventCollector
from tests.helpers.loggers import CapturedLog
from tests.helpers.sql import DEFAULT_ROLES, READER_ROLE, SALES_ROLE, FakeSqlExecutor
from tests.unit.http.doubles import ROLES_CLAIM, SignToken
from tests.unit.http.fastapi.sql.doubles import (
    SELECT_ONE,
    SQL_PATH,
    AuthenticatedClient,
    PostSql,
    RolesApp,
    RolesClient,
)

ROLE_FORBIDDEN = "role_admin_evil"
_SINGLE_ROLE = {"allowed_roles": (), "default_role": READER_ROLE}


class TestCallerWithoutIdentity:
    @pytest.mark.parametrize(
        "connection", [{}, {"default_role": READER_ROLE}], ids=["no-default", "default-role"]
    )
    def test_a_request_without_identity_is_denied_with_the_standard_body(
        self,
        connection: dict[str, Any],
        executor: FakeSqlExecutor,
        roles_app: RolesApp,
        post_sql: PostSql,
    ) -> None:
        """No identity means no caller: 403, nothing run, ``default_role`` never a fallback."""
        client = TestClient(roles_app(executor, **connection), raise_server_exceptions=False)

        response = post_sql(client)

        assert (response.status_code, response.json(), executor.calls) == (
            403,
            {
                "detail": {
                    "code": "forbidden",
                    "message": "SQL connection 'analytics' derives its roles from the verified "
                    "identity, which carries no allowed role for this connection",
                    "trace_id": None,
                }
            },
            [],
        )


class TestEffectiveRoles:
    @pytest.mark.parametrize(
        ("identity", "body", "connection", "expected"),
        [
            pytest.param(ANONYMOUS, {}, {}, (403, []), id="anonymous-is-not-a-caller"),
            pytest.param(
                make(Identity, subject="user-1", roles=()), {}, {}, (403, []), id="no-role-held"
            ),
            pytest.param(
                make(Identity, subject="user-1", roles=(READER_ROLE,)),
                {},
                {},
                (200, [(READER_ROLE,)]),
                id="single-role",
            ),
            pytest.param(
                make(Identity, subject="user-1", roles=(READER_ROLE, ROLE_FORBIDDEN)),
                {},
                {},
                (200, [(READER_ROLE,)]),
                id="held-role-outside-allowlist-dropped",
            ),
            pytest.param(
                make(Identity, subject="user-1", roles=(ROLE_FORBIDDEN,)),
                {},
                {},
                (403, []),
                id="empty-intersection-denied",
            ),
            pytest.param(
                make(Identity, subject="user-1", roles=(ROLE_FORBIDDEN,)),
                {},
                {"default_role": READER_ROLE},
                (403, []),
                id="default-role-never-replaces-intersection",
            ),
            pytest.param(
                make(Identity, subject="user-1", roles=DEFAULT_ROLES),
                {},
                {},
                (200, [DEFAULT_ROLES]),
                id="every-authorized-role-without-body-roles",
            ),
            pytest.param(
                make(Identity, subject="user-1", roles=DEFAULT_ROLES),
                {"roles": [SALES_ROLE]},
                {},
                (200, [(SALES_ROLE,)]),
                id="body-narrows",
            ),
            pytest.param(
                make(Identity, subject="user-1", roles=(READER_ROLE,)),
                {"roles": [SALES_ROLE]},
                {},
                (403, []),
                id="body-cannot-pick-an-unheld-role",
            ),
            pytest.param(
                make(Identity, subject="user-1", roles=(READER_ROLE, ROLE_FORBIDDEN)),
                {"roles": [ROLE_FORBIDDEN]},
                {},
                (403, []),
                id="body-cannot-pick-outside-the-allowlist",
            ),
            pytest.param(
                make(Identity, subject="user-1", roles=DEFAULT_ROLES),
                {"roles": []},
                {},
                (200, [DEFAULT_ROLES]),
                id="empty-body-roles-narrow-nothing",
            ),
            pytest.param(
                make(Identity, subject="user-1", roles=DEFAULT_ROLES),
                {"role": SALES_ROLE},
                {},
                (422, []),
                id="singular-role-field-rejected",
            ),
            pytest.param(
                make(Identity, subject="user-1", roles=(SALES_ROLE,)),
                {},
                _SINGLE_ROLE,
                (200, [(READER_ROLE,)]),
                id="single-role-connection-serves-its-default-role",
            ),
            pytest.param(
                make(Identity, subject="user-1", roles=(SALES_ROLE,)),
                {"roles": [SALES_ROLE]},
                _SINGLE_ROLE,
                (403, []),
                id="single-role-connection-rejects-body-roles",
            ),
        ],
    )
    def test_the_query_runs_only_with_roles_the_identity_holds_inside_the_allowlist(
        self,
        identity: Identity,
        body: dict[str, Any],
        connection: dict[str, Any],
        expected: tuple[int, list[tuple[str, ...]]],
        executor: FakeSqlExecutor,
        roles_client: RolesClient,
        post_sql: PostSql,
    ) -> None:
        """Identity and body can only narrow; a single-role connection ignores both."""
        client = roles_client(executor, identity=identity, **connection)

        response = post_sql(client, **body)

        assert (response.status_code, executor.roles_run) == expected


class TestRolesFromAVerifiedToken:
    def test_roles_flow_from_a_real_verified_token(
        self,
        executor: FakeSqlExecutor,
        authenticated_client: AuthenticatedClient,
        jwt_authenticator: JwtAuthenticator,
        sign: SignToken,
    ) -> None:
        """The whole chain: signed token → verified identity → effective roles."""
        token = sign(aud=TEST_AUDIENCE, **{ROLES_CLAIM: list(DEFAULT_ROLES)})

        response = authenticated_client(executor, jwt_authenticator).post(
            SQL_PATH, json=SELECT_ONE, headers={"Authorization": f"Bearer {token}"}
        )

        assert (response.status_code, executor.roles_run) == (200, [DEFAULT_ROLES])

    def test_a_malformed_roles_claim_is_refused_end_to_end(
        self,
        executor: FakeSqlExecutor,
        authenticated_client: AuthenticatedClient,
        jwt_authenticator: JwtAuthenticator,
        sign: SignToken,
    ) -> None:
        """A claim that is not a string or a list of strings authorizes nothing."""
        token = sign(aud=TEST_AUDIENCE, **{ROLES_CLAIM: [READER_ROLE, 7]})

        response = authenticated_client(executor, jwt_authenticator).post(
            SQL_PATH, json=SELECT_ONE, headers={"Authorization": f"Bearer {token}"}
        )

        assert (response.status_code, executor.calls) == (403, [])

    def test_unauthenticated_request_never_reaches_the_endpoint(
        self,
        executor: FakeSqlExecutor,
        authenticated_client: AuthenticatedClient,
        jwt_authenticator: JwtAuthenticator,
        post_sql: PostSql,
    ) -> None:
        """Without a token the middleware answers 401 before any role resolution."""
        response = post_sql(authenticated_client(executor, jwt_authenticator))

        assert (response.status_code, executor.calls) == (401, [])


class TestNonJwtMechanismDerivesRoles:
    def test_a_non_jwt_mechanism_derives_the_same_roles(
        self, executor: FakeSqlExecutor, authenticated_client: AuthenticatedClient
    ) -> None:
        """Agnosticism: swapping the mechanism changes no rule and no SQL config."""
        response = authenticated_client(executor, HeaderAuthenticator()).post(
            SQL_PATH,
            json=SELECT_ONE,
            headers={SUBJECT_HEADER: "user-1", ROLES_HEADER: f"{READER_ROLE},{ROLE_FORBIDDEN}"},
        )

        assert (response.status_code, executor.roles_run) == (200, [(READER_ROLE,)])

    def test_a_non_jwt_mechanism_narrows_through_the_body_too(
        self, executor: FakeSqlExecutor, authenticated_client: AuthenticatedClient
    ) -> None:
        """The body rule is the endpoint's, not the mechanism's: it holds for both."""
        response = authenticated_client(executor, HeaderAuthenticator()).post(
            SQL_PATH,
            json={**SELECT_ONE, "roles": [SALES_ROLE]},
            headers={SUBJECT_HEADER: "user-1", ROLES_HEADER: f"{READER_ROLE},{SALES_ROLE}"},
        )

        assert (response.status_code, executor.roles_run) == (200, [(SALES_ROLE,)])

    def test_a_non_jwt_mechanism_refuses_an_unknown_caller(
        self,
        executor: FakeSqlExecutor,
        authenticated_client: AuthenticatedClient,
        post_sql: PostSql,
    ) -> None:
        """The refusal path is the mechanism's, the 401 shape is the framework's."""
        response = post_sql(authenticated_client(executor, HeaderAuthenticator()))

        assert (response.status_code, executor.calls) == (401, [])


class TestSqlEndpointSpanLabels:
    @pytest.mark.parametrize(
        ("identity", "body", "connection", "labels"),
        [
            pytest.param(
                make(Identity, subject="user-1", mechanism="test", roles=DEFAULT_ROLES),
                {"roles": [SALES_ROLE, SALES_ROLE]},
                {},
                (SALES_ROLE, "test", False),
                id="role-requested-twice-labelled-once",
            ),
            pytest.param(
                make(Identity, subject="user-42", mechanism="test", roles=DEFAULT_ROLES),
                {"roles": [SALES_ROLE]},
                {},
                (SALES_ROLE, "test", False),
                id="effective-roles-and-mechanism-never-the-subject",
            ),
            pytest.param(
                make(Identity, subject="user-1", mechanism="test", roles=(SALES_ROLE,)),
                {},
                _SINGLE_ROLE,
                (READER_ROLE, "test", False),
                id="single-role-connection-names-its-default-role",
            ),
        ],
    )
    def test_the_span_states_the_privileges_the_query_ran_with(
        self,
        identity: Identity,
        body: dict[str, Any],
        connection: dict[str, Any],
        labels: tuple[str, str, bool],
        roles_client: RolesClient,
        post_sql: PostSql,
    ) -> None:
        """The span names the roles and the mechanism of the run, never who ran it."""
        observer = EventCollector()
        client = roles_client(
            FakeSqlExecutor(),
            identity=identity,
            observability=Observability([observer]),
            **connection,
        )

        response = post_sql(client, **body)

        meta = observer.events[0].meta
        assert (response.status_code, (meta["roles"], meta["mechanism"], "subject" in meta)) == (
            200,
            labels,
        )

    def test_a_request_refused_for_its_roles_opens_no_span(
        self, roles_client: RolesClient, post_sql: PostSql
    ) -> None:
        """The body roles are judged before the span: a refusal is not a query that ran."""
        observer = EventCollector()
        client = roles_client(
            FakeSqlExecutor(),
            identity=make(Identity, subject="user-1", roles=(SALES_ROLE,)),
            observability=Observability([observer]),
            **_SINGLE_ROLE,
        )

        response = post_sql(client, roles=[SALES_ROLE])

        assert (response.status_code, observer.events) == (403, [])


class TestMountNotice:
    @pytest.mark.parametrize(
        ("connection", "roles_bound"),
        [({}, True), (_SINGLE_ROLE, False)],
        ids=["roles-bound", "shared-role"],
    )
    def test_the_mount_warns_whether_the_caller_roles_bind_the_connection(
        self,
        caplog: pytest.LogCaptureFixture,
        connection: dict[str, Any],
        roles_bound: bool,
        executor: FakeSqlExecutor,
        roles_app: RolesApp,
    ) -> None:
        """A shared role serves every caller with the same privileges; the notice says so."""
        roles_app(executor, **connection)

        assert CapturedLog(caplog).named(HttpEvent.SQL_ENDPOINT_MOUNTED) == [
            {
                LogField.HTTP_ROUTE: SQL_PATH,
                StoresKey.CONNECTION: "analytics",
                HttpKey.ROLES_BOUND: roles_bound,
            }
        ]
