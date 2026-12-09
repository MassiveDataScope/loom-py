"""Tests for the optional per-connection SQL endpoint (spec §3/§7.7)."""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator
from http import HTTPStatus
from typing import Any

import httpx
import pytest
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient

from loom.core.errors import SystemError as LoomSystemError
from loom.core.observability.event import EventKind, Scope
from loom.core.observability.observability import Observability
from loom.core.stores.sql.abc import SqlExecutionError
from loom.core.stores.sql.config import SqlConfig, SqlConnectionConfig, SqlEndpointConfig
from loom.core.stores.sql.service import SqlQueryService
from loom.core.tracing import set_trace_id
from loom.http.asgi import BodySizeLimitMiddleware, BodyTooLarge, ErrorField
from loom.http.event import HttpEvent
from loom.http.fastapi.sql.endpoints import mount_sql_endpoints
from tests.helpers.asgi import (
    AnotherRequestsRefusal,
    HttpExceptionRecorder,
    RaisingReceive,
    failing_http_exception_handler,
)
from tests.helpers.deep_json import assert_too_deep_for_msgspec, fixed_thread_stack, nested_array
from tests.unit.core.sql._fakes import (
    FakeSqlExecutor,
    make_connection_config,
    make_sql_config,
)
from tests.unit.http.fastapi.doubles import RecordingLifecycleObserver

_MALFORMED_BODY_MESSAGE = "Request body is not valid JSON"


def _endpoint_connection(**overrides: Any) -> SqlConnectionConfig:
    """Connection with its endpoint enabled in the single-role 'external' shape.

    These tests cover the envelope, the input edge and the error bodies; role
    binding to verified claims has its own suite
    (``test_sql_endpoint_roles_claim.py``), so the connection here uses the
    only shape ``auth: external`` admits: empty allowlist plus ``default_role``.
    """
    params: dict[str, Any] = {
        "allowed_roles": (),
        "sql_endpoint": SqlEndpointConfig(enabled=True, auth="external"),
    }
    params.update(overrides)
    return make_connection_config(**params)


def _make_app(config: SqlConfig, executors: dict[str, FakeSqlExecutor]) -> FastAPI:
    app = FastAPI()
    service = SqlQueryService(executors=dict(executors), config=config)
    mount_sql_endpoints(app, service=service, config=config)
    return app


def _client(executor: FakeSqlExecutor, **conn_overrides: Any) -> TestClient:
    config = make_sql_config(analytics=_endpoint_connection(**conn_overrides))
    app = _make_app(config, {"analytics": executor})
    return TestClient(app, raise_server_exceptions=False)


class TestSqlEndpointEnvelope:
    def test_returns_200_with_the_standard_tabular_envelope(
        self,
    ) -> None:
        """A successful SELECT responds the single envelope with columns, rows, paging."""
        client = _client(FakeSqlExecutor())
        response = client.post("/sql/analytics", json={"sql": "SELECT id, name FROM t"})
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
        self,
    ) -> None:
        """``sql_endpoint.path`` replaces the ``/sql/{name}`` default."""
        client = _client(
            FakeSqlExecutor(),
            sql_endpoint=SqlEndpointConfig(enabled=True, auth="external", path="/query/analytics"),
        )
        response = client.post("/query/analytics", json={"sql": "SELECT 1"})
        assert response.status_code == 200

    def test_forwards_sql_parameters_limit_and_offset_to_the_service(
        self,
    ) -> None:
        """The allowed body fields reach the SQL service untouched."""
        executor = FakeSqlExecutor()
        client = _client(executor)
        client.post(
            "/sql/analytics",
            json={
                "sql": "SELECT {x:Int64}",
                "parameters": {"x": 1},
                "limit": 5,
                "offset": 2,
            },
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
    def test_does_not_mount_connections_with_endpoint_disabled(
        self,
    ) -> None:
        """A connection without ``enabled: true`` exposes no HTTP route (double opt-in)."""
        config = make_sql_config(
            analytics=_endpoint_connection(),
            reporting=make_connection_config(),
        )
        app = _make_app(config, {"analytics": FakeSqlExecutor(), "reporting": FakeSqlExecutor()})
        client = TestClient(app, raise_server_exceptions=False)
        response = client.post("/sql/reporting", json={"sql": "SELECT 1"})
        assert response.status_code == 404

    def test_does_not_mount_enabled_connections_without_auth_field(
        self,
    ) -> None:
        """``enabled: true`` without an explicit ``auth`` does NOT mount (B2 resolved)."""
        config = make_sql_config(
            analytics=_endpoint_connection(),
            reporting=make_connection_config(
                allowed_roles=(), sql_endpoint=SqlEndpointConfig(enabled=True)
            ),
        )
        app = _make_app(config, {"analytics": FakeSqlExecutor(), "reporting": FakeSqlExecutor()})
        client = TestClient(app, raise_server_exceptions=False)
        response = client.post("/sql/reporting", json={"sql": "SELECT 1"})
        assert response.status_code == 404


class TestSqlEndpointRoleGate:
    def test_returns_403_with_standard_body_when_role_is_not_allowed(
        self,
    ) -> None:
        """A role outside the allowlist responds 403 with the HttpErrorMapper body."""
        client = _client(FakeSqlExecutor())
        response = client.post(
            "/sql/analytics", json={"sql": "SELECT 1", "roles": ["role_intruder"]}
        )
        detail = response.json()["detail"]
        assert (response.status_code, detail["code"], "trace_id" in detail) == (
            403,
            "forbidden",
            True,
        )

    def test_single_role_endpoint_always_applies_the_pinned_default_role(
        self,
    ) -> None:
        """With no allowlist every query runs with the one pinned ``default_role``."""
        executor = FakeSqlExecutor()
        client = _client(executor)
        client.post("/sql/analytics", json={"sql": "SELECT 1"})
        assert executor.calls[0].options.roles == ("role_viz_reader",)


class TestSqlEndpointErrorBodies:
    def test_returns_422_with_standard_body_when_backend_rejects_the_sql(
        self,
    ) -> None:
        """A backend SqlExecutionError responds 422 with the rule_violation code."""
        client = _client(FakeSqlExecutor(error=SqlExecutionError("ClickHouse error 62")))
        response = client.post("/sql/analytics", json={"sql": "SELEC 1"})
        detail = response.json()["detail"]
        assert (response.status_code, detail["code"]) == (422, "rule_violation")

    def test_a_backend_system_failure_answers_the_fixed_500_and_logs_its_message(
        self,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        client = _client(FakeSqlExecutor(error=LoomSystemError("clickhouse.internal:9000 refused")))

        response = client.post("/sql/analytics", json={"sql": "SELECT 1"})

        assert (response.status_code, response.json()) == (
            500,
            {
                "detail": {
                    "code": "system_error",
                    "message": "An unexpected error occurred",
                    "trace_id": None,
                }
            },
        )
        [record] = [r for r in caplog.records if r.levelname == "ERROR"]
        assert record.exc_info is not None
        assert str(record.exc_info[1]) == "clickhouse.internal:9000 refused"

    def test_the_detail_is_built_before_a_log_handler_can_change_the_trace_id(self) -> None:
        class _ChangesTrace(logging.Handler):
            def emit(self, record: logging.LogRecord) -> None:
                set_trace_id("changed-by-the-log-handler")

        recorder = HttpExceptionRecorder()
        config = make_sql_config(analytics=_endpoint_connection())
        executor = FakeSqlExecutor(error=LoomSystemError("clickhouse.internal:9000 refused"))
        app = _make_app(config, {"analytics": executor})
        app.add_exception_handler(HTTPException, recorder)
        handler = _ChangesTrace()
        logging.getLogger("loom.rest").addHandler(handler)
        try:
            TestClient(app, raise_server_exceptions=False).post(
                "/sql/analytics", json={"sql": "SELECT 1"}
            )
        finally:
            logging.getLogger("loom.rest").removeHandler(handler)

        [refusal] = recorder.seen
        assert refusal.detail[ErrorField.TRACE_ID] is None

    @pytest.mark.parametrize(
        "error", [RuntimeError("boom"), BodyTooLarge(7)], ids=["runtime", "body-too-large"]
    )
    def test_an_unexpected_error_answers_the_generic_500_body(self, error: Exception) -> None:
        """An unhandled failure after the body was read answers the generic 500, byte for byte."""
        client = _client(FakeSqlExecutor(error=error))
        response = client.post("/sql/analytics", json={"sql": "SELECT 1"})
        assert (response.status_code, response.content) == (
            HTTPStatus.INTERNAL_SERVER_ERROR,
            b'{"code":"internal_error","message":"An unexpected error occurred","trace_id":""}',
        )


class TestSqlEndpointBodyCap:
    def test_rejects_sql_exceeding_max_sql_bytes_without_executing_it(
        self,
    ) -> None:
        """SQL larger than ``max_sql_bytes`` is rejected at the input edge (413/422)."""
        executor = FakeSqlExecutor()
        client = _client(executor, max_sql_bytes=64)
        response = client.post("/sql/analytics", json={"sql": "SELECT '" + "x" * 200 + "'"})
        assert (response.status_code in (413, 422), executor.calls) == (True, [])

    def test_the_413_body_is_the_standard_payload_too_large_body(
        self,
    ) -> None:
        """The 413 carries the same bytes as the application-wide body cap and runs nothing."""
        executor = FakeSqlExecutor()
        client = _client(executor, max_sql_bytes=64)
        response = client.post(
            "/sql/analytics",
            content=b"x" * (128 * 1024),
            headers={"content-type": "application/json"},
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
    ) -> None:
        """Only the endpoint's limit makes its 413; the wrapper answers any other refusal."""

        async def chunked() -> AsyncIterator[bytes]:
            for _ in range(3):
                yield b"x" * 10

        app = _make_app(make_sql_config(analytics=_endpoint_connection()), {})
        app.add_exception_handler(HTTPException, failing_http_exception_handler)
        app.add_middleware(wrapper, **options)
        transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            response = await client.post("/sql/analytics", content=chunked())

        errors = [r.getMessage() for r in caplog.records if r.levelname == "ERROR"]
        assert (response.status_code, errors) == (status, [HttpEvent.SQL_ENDPOINT_UNHANDLED])

    def test_the_413_reaches_a_custom_handler_uncaused_and_keyed_by_error_field(self) -> None:
        """The endpoint's own 413 is raised on its own, its detail keyed like a mapped error."""
        recorder = HttpExceptionRecorder()
        app = _make_app(make_sql_config(analytics=_endpoint_connection(max_sql_bytes=64)), {})
        app.add_exception_handler(HTTPException, recorder)
        TestClient(app).post("/sql/analytics", content=b"x" * (128 * 1024))
        [refusal] = recorder.seen
        assert ([type(key) for key in refusal.detail], refusal.__cause__, refusal.__context__) == (
            [ErrorField] * 3,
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
    def test_malformed_body_returns_the_standard_400(self, body: bytes) -> None:
        """A body that is not well-formed JSON → 400 ``bad_request``, never executed nor echoed."""
        executor = FakeSqlExecutor()
        client = _client(executor)
        response = client.post(
            "/sql/analytics", content=body, headers={"content-type": "application/json"}
        )
        detail = response.json()["detail"]
        assert (response.status_code, executor.calls) == (HTTPStatus.BAD_REQUEST, [])
        assert detail.keys() == {"code", "message", "trace_id"}
        assert (detail["code"], detail["message"]) == ("bad_request", _MALFORMED_BODY_MESSAGE)
        assert "echo-marker" not in response.text

    def test_the_400_reaches_a_custom_handler_keyed_by_error_field(self) -> None:
        """The endpoint's malformed-body refusal keys its detail like a mapped error."""
        recorder = HttpExceptionRecorder()
        app = _make_app(make_sql_config(analytics=_endpoint_connection()), {})
        app.add_exception_handler(HTTPException, recorder)
        TestClient(app).post("/sql/analytics", content=b"{not json")
        [refusal] = recorder.seen
        assert [type(key) for key in refusal.detail] == [ErrorField] * 3

    def test_too_deeply_nested_body_returns_the_standard_400(
        self,
    ) -> None:
        """Parameters nested past msgspec's recursion bound → 400, never executed."""
        executor = FakeSqlExecutor()
        client = _client(executor)
        body = b'{"sql": "SELECT 1", "parameters": {"p": ' + nested_array() + b"}}"
        assert_too_deep_for_msgspec(body)

        with fixed_thread_stack():
            response = client.post(
                "/sql/analytics", content=body, headers={"content-type": "application/json"}
            )

        detail = response.json()["detail"]
        assert (response.status_code, executor.calls) == (HTTPStatus.BAD_REQUEST, [])
        assert detail["message"] == _MALFORMED_BODY_MESSAGE

    def test_well_formed_body_of_wrong_type_stays_422(
        self,
    ) -> None:
        """Valid JSON that does not fit the schema keeps the ``rule_violation`` 422."""
        executor = FakeSqlExecutor()
        client = _client(executor)
        response = client.post("/sql/analytics", json={"sql": 1})
        detail = response.json()["detail"]
        assert (response.status_code, detail["code"], executor.calls) == (
            HTTPStatus.UNPROCESSABLE_ENTITY,
            "rule_violation",
            [],
        )

    def test_rejects_body_with_settings_without_executing_it(
        self,
    ) -> None:
        """The body never accepts ``settings``: the schema rejects it with 422."""
        executor = FakeSqlExecutor()
        client = _client(executor)
        response = client.post(
            "/sql/analytics",
            json={"sql": "SELECT 1", "settings": {"role": "role_admin_evil"}},
        )
        assert (response.status_code, executor.calls) == (422, [])


class TestSqlEndpointOpenApi:
    def test_endpoint_stays_out_of_openapi_by_default(
        self,
    ) -> None:
        """``include_in_schema`` defaults to False: the endpoint is absent from OpenAPI."""
        client = _client(FakeSqlExecutor())
        paths = client.get("/openapi.json").json()["paths"]
        assert "/sql/analytics" not in paths

    def test_endpoint_enters_openapi_when_opted_in(
        self,
    ) -> None:
        """``include_in_schema: true`` publishes the endpoint in the OpenAPI schema."""
        client = _client(
            FakeSqlExecutor(),
            sql_endpoint=SqlEndpointConfig(enabled=True, auth="external", include_in_schema=True),
        )
        paths = client.get("/openapi.json").json()["paths"]
        assert "/sql/analytics" in paths


class TestSqlEndpointSpan:
    def test_emits_the_router_runtime_equivalent_span_per_request(
        self,
    ) -> None:
        """Each request emits one START/END span with the router runtime labels (spec §3)."""
        observer = RecordingLifecycleObserver()
        config = make_sql_config(analytics=_endpoint_connection())
        app = FastAPI()
        service = SqlQueryService(executors={"analytics": FakeSqlExecutor()}, config=config)
        mount_sql_endpoints(
            app,
            service=service,
            config=config,
            observability=Observability([observer]),
        )
        client = TestClient(app, raise_server_exceptions=False)

        response = client.post("/sql/analytics", json={"sql": "SELECT 1"})

        assert response.status_code == 200
        assert [event.kind for event in observer.events] == [EventKind.START, EventKind.END]
        start = observer.events[0]
        assert (start.scope, start.name) == (Scope.USE_CASE, "execute_sql_analytics")
        assert (start.meta["route"], start.meta["method"], start.meta["read_only"]) == (
            "/sql/analytics",
            "POST",
            True,
        )
        assert (type(start.meta["status_code"]), start.meta["status_code"]) == (int, 200)
