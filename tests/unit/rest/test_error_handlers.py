"""The FastAPI error handlers keep a 5xx fixed and a rule violation addressed by its field."""

from __future__ import annotations

from http import HTTPStatus

import pytest
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient

from loom.core.errors import RuleViolationError
from loom.core.errors.codes import ErrorCode
from loom.core.tracing import get_trace_id
from loom.http.asgi import ErrorField, HttpErrorResponse
from loom.rest.fastapi._errors import http_exception_of, register_error_handlers
from loom.testing import make
from tests.helpers.loggers import CapturedLog
from tests.helpers.served_error import ServedError

_LEAKY = "store 'orders' (postgresql://db.internal:5432/orders)"


class TestRuleViolationWithoutADatabase:
    def test_a_rule_violation_answers_its_field_without_any_database(
        self, served_error: ServedError
    ) -> None:
        response = served_error.get(RuleViolationError("tenant", "no tenant is selectable"))

        assert response.status_code == HTTPStatus.UNPROCESSABLE_ENTITY
        detail = response.json()["detail"]
        assert detail[ErrorField.CODE] == ErrorCode.RULE_VIOLATION
        assert detail[ErrorField.MESSAGE] == "no tenant is selectable"
        assert detail[ErrorField.FIELD] == "tenant"
        assert ErrorField.TRACE_ID in detail


class TestHttpExceptionFixedMessage:
    @pytest.mark.parametrize(
        ("status", "message"),
        [(500, "An unexpected error occurred"), (503, "The service is temporarily unavailable")],
        ids=["500", "503"],
    )
    def test_a_5xx_http_exception_answers_the_fixed_message_and_logs_its_detail(
        self, status: int, message: str, caplog: pytest.LogCaptureFixture
    ) -> None:
        app = FastAPI()
        register_error_handlers(app)

        @app.get("/raw")
        async def raw() -> None:
            raise HTTPException(status_code=status, detail=_LEAKY)

        response = TestClient(app).get("/raw")

        assert (response.status_code, response.json()["detail"][ErrorField.MESSAGE]) == (
            status,
            message,
        )
        assert _LEAKY in CapturedLog(caplog).exception_text


class TestHttpExceptionOf:
    def test_a_reply_without_headers_gives_an_exception_with_none(self) -> None:
        response = make(HttpErrorResponse, status=HTTPStatus.NOT_FOUND, headers=())

        assert http_exception_of(response).headers is None

    def test_the_reply_headers_become_a_dict(self) -> None:
        response = make(
            HttpErrorResponse,
            status=HTTPStatus.UNAUTHORIZED,
            headers=(("WWW-Authenticate", "Bearer"),),
        )

        exc = http_exception_of(response)

        assert (exc.status_code, exc.headers) == (401, {"WWW-Authenticate": "Bearer"})

    def test_the_detail_is_the_one_the_reply_builds(self) -> None:
        response = make(HttpErrorResponse, code="conflict", message="locked", fields=(("hint", 1),))

        assert http_exception_of(response).detail == {
            ErrorField.CODE: "conflict",
            ErrorField.MESSAGE: "locked",
            ErrorField.TRACE_ID: get_trace_id(),
            "hint": 1,
        }
