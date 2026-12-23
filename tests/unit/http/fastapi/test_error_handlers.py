"""The FastAPI error handlers: a 5xx stays fixed, a rule violation names its field, and an
error served by a generated route keeps its wire bytes and what a handler observes."""

from __future__ import annotations

import json
import logging
from collections.abc import Mapping
from http import HTTPStatus
from typing import Any

import pytest
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient
from starlette.datastructures import Headers

from loom.core.errors import (
    CodedError,
    InsufficientAuthentication,
    NotFound,
    RateLimited,
    RuleViolationError,
    Unauthenticated,
)
from loom.core.errors.codes import ErrorCode
from loom.core.tracing import set_trace_id
from loom.http._asgi import ErrorField
from loom.http.event import HttpEvent
from loom.http.fastapi._error_handlers import register_error_handlers
from tests.helpers.loggers import CapturedLog
from tests.helpers.served_error import ServedError
from tests.unit.http.error_doubles import (
    FIXED_500,
    DeclaredError,
    InvalidStatus,
    NonMappingDetail,
    OverridesEntity,
    PublicDetail,
    RaisingDetail,
)

_LEAKY = "store 'orders' (postgresql://db.internal:5432/orders)"
_STEP_UP = (
    'Bearer error="insufficient_user_authentication", error_description="Step up.", '
    'max_age="300", acr_values="urn:mfa"'
)


_ORDER = (
    ("ErrorField", "code"),
    ("ErrorField", "message"),
    ("ErrorField", "trace_id"),
)
_FALLBACK_BODY = (
    b'{"detail":{"trace_id":"trace-0001","code":"%s","message":"An unexpected error occurred"}}'
)
_CASE_FIELDS = ("error", "status", "challenge", "handler_headers", "keys", "body")
_MISDECLARED = {
    "colliding-key": (OverridesEntity("User", id=1), b"not_found"),
    "raising-detail": (RaisingDetail(), b"conflict"),
    "non-mapping-detail": (NonMappingDetail(), b"conflict"),
    "invalid-status": (InvalidStatus(), b"conflict"),
}
_CASES = [
    pytest.param(
        NotFound("User", id=1),
        HTTPStatus.NOT_FOUND,
        None,
        None,
        (*_ORDER, ("ErrorField", "entity"), ("ErrorField", "id")),
        b'{"detail":{"trace_id":"trace-0001","code":"not_found",'
        b'"message":"User with id=1 not found","entity":"User","id":1}}',
        id="typed",
    ),
    pytest.param(
        PublicDetail(),
        HTTPStatus.CONFLICT,
        None,
        None,
        (*_ORDER, ("str", "hint"), ("AppKey", "tenant"), ("ErrorField", "reason")),
        b'{"detail":{"trace_id":"trace-0001","code":"conflict","message":"locked",'
        b'"hint":"retry","tenant":"acme","reason":"held"}}',
        id="public-detail",
    ),
    pytest.param(
        Unauthenticated(),
        HTTPStatus.UNAUTHORIZED,
        ("WWW-Authenticate", "Bearer"),
        None,
        _ORDER,
        b'{"detail":{"trace_id":"trace-0001","code":"unauthenticated",'
        b'"message":"Authentication required"}}',
        id="bearer-challenge",
    ),
    pytest.param(
        InsufficientAuthentication("Step up.", max_age=300, acr_values=("urn:mfa",)),
        HTTPStatus.UNAUTHORIZED,
        ("WWW-Authenticate", _STEP_UP),
        {"WWW-Authenticate": _STEP_UP},
        _ORDER,
        b'{"detail":{"trace_id":"trace-0001","code":"insufficient_authentication",'
        b'"message":"Step up."}}',
        id="step-up",
    ),
    pytest.param(
        RateLimited(1.2),
        HTTPStatus.TOO_MANY_REQUESTS,
        ("Retry-After", "2"),
        {"Retry-After": "2"},
        _ORDER,
        b'{"detail":{"trace_id":"trace-0001","code":"rate_limited",'
        b'"message":"Too many requests."}}',
        id="rate-limited",
    ),
    *(
        pytest.param(
            error,
            HTTPStatus.INTERNAL_SERVER_ERROR,
            None,
            None,
            _ORDER,
            _FALLBACK_BODY % code,
            id=name,
        )
        for name, (error, code) in _MISDECLARED.items()
    ),
]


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


class TestRawAsgiReply:
    def test_fastapi_exception_keeps_base_header_conversion(self) -> None:
        app = FastAPI()
        register_error_handlers(app)

        @app.get("/repeated")
        async def repeated() -> None:
            raise HTTPException(
                403,
                headers=Headers(raw=[(b"link", b"<first>"), (b"link", b"<second>")]),
            )

        reply = TestClient(app).get("/repeated")

        assert (reply.status_code, reply.headers.raw[0]) == (403, (b"link", b"<first>"))
        assert reply.headers.get_list("link") == ["<first>"]

    def test_a_rate_limit_declared_as_401_sends_only_the_challenge(
        self, served_error: ServedError
    ) -> None:
        error = RateLimited(retry_after=3)
        error.http_status = HTTPStatus.UNAUTHORIZED

        reply = served_error.get(error)

        assert (
            reply.status_code,
            reply.headers.get_list("www-authenticate"),
            reply.headers.get_list("retry-after"),
        ) == (401, ["Bearer"], [])

    @pytest.mark.parametrize(
        "error",
        [
            DeclaredError(401, message="sign in"),
            CodedError("Step up.", code="insufficient_authentication"),
        ],
        ids=["declared-401", "custom-insufficient-authentication"],
    )
    def test_a_mapped_401_without_an_explicit_challenge_gets_the_default(
        self, served_error: ServedError, error: CodedError
    ) -> None:
        reply = served_error.get(error)

        assert (reply.status_code, reply.headers.get("www-authenticate")) == (401, "Bearer")

    @pytest.mark.parametrize(_CASE_FIELDS, _CASES)
    def test_status_headers_and_body_bytes_stay_the_same(
        self,
        served_error: ServedError,
        error: CodedError,
        status: HTTPStatus,
        challenge: tuple[str, str] | None,
        handler_headers: dict[str, str] | None,
        keys: tuple[tuple[str, str], ...],
        body: bytes,
    ) -> None:
        del handler_headers, keys
        extra = [(challenge[0].lower().encode(), challenge[1].encode())] if challenge else []

        assert served_error.raw_reply(error) == (
            status,
            [
                *extra,
                (b"content-length", str(len(body)).encode()),
                (b"content-type", b"application/json"),
                (b"x-request-id", served_error.trace_id.encode()),
            ],
            body,
        )


class TestHandlerObservation:
    @pytest.mark.parametrize(_CASE_FIELDS, _CASES)
    def test_a_registered_handler_sees_the_same_exception(
        self,
        served_error: ServedError,
        error: CodedError,
        status: HTTPStatus,
        challenge: tuple[str, str] | None,
        handler_headers: dict[str, str] | None,
        keys: tuple[tuple[str, str], ...],
        body: bytes,
    ) -> None:
        del challenge
        seen = served_error.handled(error)

        assert type(seen) is HTTPException
        assert type(seen.status_code) is HTTPStatus
        assert seen.status_code == status
        assert [(type(key).__name__, str(key)) for key in seen.detail] == list(keys)
        assert {str(key): value for key, value in seen.detail.items()} == json.loads(body)["detail"]
        assert seen.headers == handler_headers
        assert seen.__cause__ is error

    def test_a_public_detail_changing_the_trace_id_is_seen_in_the_detail(
        self, served_error: ServedError
    ) -> None:
        """Declared change: the trace id is read when the detail is built, after the hook."""

        class _ChangesTrace(PublicDetail):
            def public_detail(self) -> Mapping[str, Any]:
                set_trace_id("changed-by-the-hook")
                return {}

        seen = served_error.handled(_ChangesTrace())

        assert seen.detail[ErrorField.TRACE_ID] == "changed-by-the-hook"


class TestMisdeclaration:
    @pytest.mark.parametrize(
        "error",
        [error for error, _ in _MISDECLARED.values()],
        ids=list(_MISDECLARED),
    )
    def test_the_fixed_500_is_logged_once_with_the_failure(
        self, served_error: ServedError, error: CodedError, caplog: pytest.LogCaptureFixture
    ) -> None:
        with caplog.at_level(logging.ERROR, logger="loom.http.errors"):
            seen = served_error.handled(error)

        [record] = [r for r in caplog.records if r.name == "loom.http.errors"]
        assert (record.levelno, record.getMessage(), record.exc_info is not None) == (
            logging.ERROR,
            HttpEvent.HTTP_ERROR_MISDECLARED,
            True,
        )
        assert seen.detail[ErrorField.MESSAGE] == FIXED_500
