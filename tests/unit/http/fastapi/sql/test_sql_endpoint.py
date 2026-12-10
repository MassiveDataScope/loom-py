"""Tests for the optional per-connection SQL endpoint (spec §3/§7.7)."""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator
from http import HTTPStatus
from typing import Any

import msgspec
import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient

from loom.core.errors import SystemError as LoomSystemError
from loom.core.observability.event import EventKind, Scope
from loom.core.observability.observability import Observability
from loom.core.stores.event import StoresKey
from loom.core.stores.sql.abc import SqlExecutionError
from loom.core.stores.sql.config import SqlConnectionConfig, SqlEndpointConfig
from loom.http.asgi import BodySizeLimitMiddleware, BodyTooLarge, ErrorField
from loom.http.event import HttpEvent
from loom.testing import make
from tests.helpers.asgi import (
    AnotherRequestsRefusal,
    HttpExceptionRecorder,
    RaisingReceive,
    failing_http_exception_handler,
)
from tests.helpers.deep_json import assert_too_deep_for_msgspec, fixed_thread_stack, nested_array
from tests.helpers.lifecycle import EventCollector
from tests.helpers.loggers import CapturedLog
from tests.helpers.openapi import OpenApiDocument
from tests.helpers.sql import FakeSqlExecutor, make_connection_config, make_sql_config
from tests.unit.http.doubles import AsgiClient
from tests.unit.http.fastapi.sql.doubles import (
    EXTERNAL_CONNECTION,
    SELECT_ONE,
    SQL_PATH,
    ExternalClient,
    PostSql,
    SqlApp,
)

_MALFORMED_BODY = {
    "detail": {
        "code": "bad_request",
        "message": "Request body is not valid JSON",
        "trace_id": None,
    }
}


class TestSqlEndpointEnvelope:
    def test_returns_200_with_the_standard_tabular_envelope(
        self, executor: FakeSqlExecutor, external_client: ExternalClient
    ) -> None:
        """A successful SELECT responds the single envelope with columns, rows, paging."""
        response = external_client(executor).post(SQL_PATH, json={"sql": "SELECT id, name FROM t"})

        assert (response.status_code, response.json()) == (
            200,
            {
                "columns": [
                    {"name": "id", "type": "UInt64"},
                    {"name": "name", "type": "String"},
                ],
                "rows": [[1, "alpha"], [2, "beta"]],
                "row_count": 2,
                "limit": 1000,
                "offset": 0,
                "has_more": False,
                "elapsed_ms": 1.5,
            },
        )

    def test_mounts_on_the_custom_path_when_declared(
        self, executor: FakeSqlExecutor, external_client: ExternalClient
    ) -> None:
        """``sql_endpoint.path`` replaces the ``/sql/{name}`` default."""
        client = external_client(
            executor,
            sql_endpoint=make(
                SqlEndpointConfig, enabled=True, auth="external", path="/query/analytics"
            ),
        )

        response = client.post("/query/analytics", json=SELECT_ONE)

        assert response.status_code == 200

    def test_forwards_sql_parameters_limit_and_offset_to_the_service(
        self, executor: FakeSqlExecutor, external_client: ExternalClient
    ) -> None:
        """The allowed body fields reach the SQL service untouched."""
        external_client(executor).post(
            SQL_PATH,
            json={"sql": "SELECT {x:Int64}", "parameters": {"x": 1}, "limit": 5, "offset": 2},
        )

        call = executor.calls[0]
        assert (
            call.sql,
            dict(call.parameters or {}),
            call.options.roles,
            call.options.limit,
            call.options.offset,
        ) == ("SELECT {x:Int64}", {"x": 1}, ("role_viz_reader",), 5, 2)


class TestSqlEndpointMounting:
    @pytest.mark.parametrize(
        "reporting",
        [
            make_connection_config(),
            make_connection_config(
                allowed_roles=(), sql_endpoint=make(SqlEndpointConfig, enabled=True)
            ),
        ],
        ids=["endpoint-disabled", "enabled-without-auth"],
    )
    def test_a_connection_without_the_double_opt_in_exposes_no_route(
        self, reporting: SqlConnectionConfig, sql_app: SqlApp
    ) -> None:
        """Only ``enabled: true`` plus an explicit ``auth`` mounts a route (double opt-in)."""
        config = make_sql_config(analytics=EXTERNAL_CONNECTION, reporting=reporting)
        app = sql_app(config, {"analytics": FakeSqlExecutor(), "reporting": FakeSqlExecutor()})

        response = TestClient(app, raise_server_exceptions=False).post(
            "/sql/reporting", json=SELECT_ONE
        )

        assert response.status_code == 404


class TestSqlEndpointRoleGate:
    def test_returns_403_with_standard_body_when_role_is_not_allowed(
        self, executor: FakeSqlExecutor, external_client: ExternalClient, post_sql: PostSql
    ) -> None:
        """A role outside the allowlist responds 403 with the HttpErrorMapper body."""
        response = post_sql(external_client(executor), roles=["role_intruder"])

        assert (response.status_code, response.json()) == (
            403,
            {
                "detail": {
                    "code": "forbidden",
                    "message": "Role 'role_intruder' is not allowed for SQL connection 'analytics'",
                    "trace_id": None,
                }
            },
        )

    def test_single_role_endpoint_always_applies_the_pinned_default_role(
        self, executor: FakeSqlExecutor, external_client: ExternalClient, post_sql: PostSql
    ) -> None:
        """With no allowlist every query runs with the one pinned ``default_role``."""
        post_sql(external_client(executor))

        assert executor.calls[0].options.roles == ("role_viz_reader",)


class TestSqlEndpointErrorBodies:
    def test_returns_422_with_standard_body_when_backend_rejects_the_sql(
        self, external_client: ExternalClient
    ) -> None:
        """A backend SqlExecutionError responds 422 with the rule_violation code."""
        client = external_client(FakeSqlExecutor(error=SqlExecutionError("ClickHouse error 62")))

        response = client.post(SQL_PATH, json={"sql": "SELEC 1"})

        assert (response.status_code, response.json()["detail"]["code"]) == (
            422,
            "rule_violation",
        )

    def test_a_backend_system_failure_answers_the_fixed_500_and_logs_its_message(
        self, caplog: pytest.LogCaptureFixture, external_client: ExternalClient, post_sql: PostSql
    ) -> None:
        client = external_client(
            FakeSqlExecutor(error=LoomSystemError("clickhouse.internal:9000 refused"))
        )

        response = post_sql(client)

        entries = CapturedLog(caplog, "loom.http.fastapi.sql.endpoints").entries
        assert (response.status_code, response.json(), entries[1:]) == (
            500,
            {
                "detail": {
                    "code": "system_error",
                    "message": "An unexpected error occurred",
                    "trace_id": None,
                }
            },
            [
                (
                    HttpEvent.SQL_ENDPOINT_FAILED,
                    logging.ERROR,
                    {StoresKey.CONNECTION: "analytics"},
                    "clickhouse.internal:9000 refused",
                )
            ],
        )

    @pytest.mark.usefixtures("trace_changing_handler")
    def test_the_detail_is_built_before_a_log_handler_can_change_the_trace_id(
        self, sql_app: SqlApp, post_sql: PostSql
    ) -> None:
        recorder = HttpExceptionRecorder()
        executor = FakeSqlExecutor(error=LoomSystemError("clickhouse.internal:9000 refused"))
        app = sql_app(make_sql_config(analytics=EXTERNAL_CONNECTION), {"analytics": executor})
        app.add_exception_handler(HTTPException, recorder)

        post_sql(TestClient(app, raise_server_exceptions=False))

        [refusal] = recorder.seen
        assert refusal.detail == {
            ErrorField.CODE: "system_error",
            ErrorField.MESSAGE: "An unexpected error occurred",
            ErrorField.TRACE_ID: None,
        }

    @pytest.mark.parametrize(
        "error", [RuntimeError("boom"), BodyTooLarge(7)], ids=["runtime", "body-too-large"]
    )
    def test_an_unexpected_error_answers_the_generic_500_body(
        self, error: Exception, external_client: ExternalClient, post_sql: PostSql
    ) -> None:
        """An unhandled failure after the body was read answers the generic 500, byte for byte."""
        response = post_sql(external_client(FakeSqlExecutor(error=error)))

        assert (response.status_code, response.content) == (
            HTTPStatus.INTERNAL_SERVER_ERROR,
            b'{"code":"internal_error","message":"An unexpected error occurred","trace_id":""}',
        )


class TestSqlEndpointBodyCap:
    def test_rejects_sql_exceeding_max_sql_bytes_without_executing_it(
        self, executor: FakeSqlExecutor, external_client: ExternalClient
    ) -> None:
        """SQL larger than ``max_sql_bytes`` inside an accepted body is a 422 at the input edge."""
        client = external_client(executor, max_sql_bytes=64)

        response = client.post(SQL_PATH, json={"sql": "SELECT '" + "x" * 200 + "'"})

        assert (response.status_code, response.json()["detail"]["message"], executor.calls) == (
            422,
            "SQL statement exceeds max_sql_bytes (64)",
            [],
        )

    def test_the_413_body_is_the_standard_payload_too_large_body(
        self, executor: FakeSqlExecutor, external_client: ExternalClient
    ) -> None:
        """The 413 carries the same bytes as the application-wide body cap and runs nothing."""
        client = external_client(executor, max_sql_bytes=64)

        response = client.post(
            SQL_PATH, content=b"x" * (128 * 1024), headers={"content-type": "application/json"}
        )

        assert (response.status_code, response.content, executor.calls) == (
            413,
            b'{"detail":{"code":"payload_too_large","message":"Request body exceeds the maximum'
            b' accepted size (65600 bytes)","trace_id":null}}',
            [],
        )

    @pytest.mark.parametrize(
        ("wrapper", "options", "status"),
        [
            (BodySizeLimitMiddleware, {"max_bytes": 16}, 413),
            (RaisingReceive, {"error": BodyTooLarge(7)}, 500),
            (AnotherRequestsRefusal, {}, 500),
        ],
        ids=["application-cap", "raised-by-the-transport", "another-requests-refusal"],
    )
    async def test_a_refusal_its_own_limit_did_not_make_is_an_unhandled_failure(
        self,
        caplog: pytest.LogCaptureFixture,
        wrapper: type,
        options: dict[str, Any],
        status: int,
        sql_app: SqlApp,
        asgi_client: AsgiClient,
        chunked_body: AsyncIterator[bytes],
    ) -> None:
        """Only the endpoint's limit makes its 413; the wrapper answers any other refusal."""
        app = sql_app(make_sql_config(analytics=EXTERNAL_CONNECTION))
        app.add_exception_handler(HTTPException, failing_http_exception_handler)
        app.add_middleware(wrapper, **options)

        async with asgi_client(app, raise_app_exceptions=False) as client:
            response = await client.post(SQL_PATH, content=chunked_body)

        assert (response.status_code, CapturedLog(caplog).errors) == (
            status,
            [(HttpEvent.SQL_ENDPOINT_UNHANDLED, {StoresKey.CONNECTION: "analytics"})],
        )

    def test_the_413_reaches_a_custom_handler_uncaused_and_keyed_by_error_field(
        self, sql_app: SqlApp
    ) -> None:
        """The endpoint's own 413 is raised on its own, its detail keyed like a mapped error."""
        recorder = HttpExceptionRecorder()
        connection = msgspec.structs.replace(EXTERNAL_CONNECTION, max_sql_bytes=64)
        app = sql_app(make_sql_config(analytics=connection))
        app.add_exception_handler(HTTPException, recorder)

        TestClient(app).post(SQL_PATH, content=b"x" * (128 * 1024))

        [refusal] = recorder.seen
        assert (list(refusal.detail), refusal.__cause__, refusal.__context__) == (
            [ErrorField.CODE, ErrorField.MESSAGE, ErrorField.TRACE_ID],
            None,
            None,
        )


class TestSqlEndpointRequestBody:
    @pytest.mark.parametrize(
        "body",
        [
            b"\x1f\x8b\x08\x00" + b"\x00" * 128,
            b"{not json",
            b"",
            b'{"sql": "SELECT \xff"}',
            b'{"sql": "echo-marker',
        ],
        ids=["gzip_like", "syntax", "empty", "not_utf8_in_string", "unterminated-marker"],
    )
    def test_malformed_body_returns_the_standard_400(
        self, body: bytes, executor: FakeSqlExecutor, external_client: ExternalClient
    ) -> None:
        """A body that is not well-formed JSON → 400 ``bad_request``, never executed nor echoed."""
        client = external_client(executor)

        response = client.post(SQL_PATH, content=body, headers={"content-type": "application/json"})

        assert (response.status_code, response.json(), executor.calls) == (
            HTTPStatus.BAD_REQUEST,
            _MALFORMED_BODY,
            [],
        )

    def test_the_400_reaches_a_custom_handler_keyed_by_error_field(self, sql_app: SqlApp) -> None:
        """The endpoint's malformed-body refusal keys its detail like a mapped error."""
        recorder = HttpExceptionRecorder()
        app = sql_app(make_sql_config(analytics=EXTERNAL_CONNECTION))
        app.add_exception_handler(HTTPException, recorder)

        TestClient(app).post(SQL_PATH, content=b"{not json")

        [refusal] = recorder.seen
        assert list(refusal.detail) == [ErrorField.CODE, ErrorField.MESSAGE, ErrorField.TRACE_ID]

    def test_too_deeply_nested_body_returns_the_standard_400(
        self, executor: FakeSqlExecutor, external_client: ExternalClient
    ) -> None:
        """Parameters nested past msgspec's recursion bound → 400, never executed."""
        client = external_client(executor)
        body = b'{"sql": "SELECT 1", "parameters": {"p": ' + nested_array() + b"}}"
        assert_too_deep_for_msgspec(body)

        with fixed_thread_stack():
            response = client.post(
                SQL_PATH, content=body, headers={"content-type": "application/json"}
            )

        assert (response.status_code, response.json(), executor.calls) == (
            HTTPStatus.BAD_REQUEST,
            _MALFORMED_BODY,
            [],
        )

    @pytest.mark.parametrize(
        "body",
        [{"sql": 1}, {"sql": "SELECT 1", "settings": {"role": "role_admin_evil"}}],
        ids=["wrong-type", "settings"],
    )
    def test_a_body_outside_the_schema_is_a_422_never_executed(
        self, body: dict[str, Any], executor: FakeSqlExecutor, external_client: ExternalClient
    ) -> None:
        """Valid JSON that does not fit the schema, ``settings`` included, keeps the 422."""
        response = external_client(executor).post(SQL_PATH, json=body)

        assert (response.status_code, response.json()["detail"]["code"], executor.calls) == (
            HTTPStatus.UNPROCESSABLE_ENTITY,
            "rule_violation",
            [],
        )


class TestSqlEndpointOpenApi:
    @pytest.mark.parametrize(
        ("include_in_schema", "is_listed"),
        [(False, False), (True, True)],
        ids=["default-absent", "opted-in"],
    )
    def test_the_endpoint_is_in_openapi_only_when_opted_in(
        self,
        include_in_schema: bool,
        is_listed: bool,
        executor: FakeSqlExecutor,
        external_client: ExternalClient,
    ) -> None:
        """``include_in_schema`` publishes the endpoint in the OpenAPI schema."""
        client = external_client(
            executor,
            sql_endpoint=make(
                SqlEndpointConfig,
                enabled=True,
                auth="external",
                include_in_schema=include_in_schema,
            ),
        )

        paths = OpenApiDocument.served_by(client).paths

        assert (SQL_PATH in paths) == is_listed


class TestSqlEndpointSpan:
    def test_emits_the_router_runtime_equivalent_span_per_request(
        self, sql_app: SqlApp, post_sql: PostSql
    ) -> None:
        """Each request emits one START/END span with the router runtime labels (spec §3)."""
        observer = EventCollector()
        app = sql_app(
            make_sql_config(analytics=EXTERNAL_CONNECTION),
            {"analytics": FakeSqlExecutor()},
            observability=Observability([observer]),
        )

        response = post_sql(TestClient(app, raise_server_exceptions=False))

        start = observer.events[0]
        assert (
            response.status_code,
            [event.kind for event in observer.events],
            (start.scope, start.name),
            (start.meta["route"], start.meta["method"], start.meta["read_only"]),
            (type(start.meta["status_code"]), start.meta["status_code"]),
        ) == (
            200,
            [EventKind.START, EventKind.END],
            (Scope.USE_CASE, "execute_sql_analytics"),
            (SQL_PATH, "POST", True),
            (int, 200),
        )
