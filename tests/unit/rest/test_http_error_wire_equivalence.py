"""An error served by a generated route keeps its wire bytes and what a handler observes."""

from __future__ import annotations

import json
import logging
from collections.abc import Mapping
from enum import StrEnum
from http import HTTPStatus
from typing import Any

import pytest
from fastapi import HTTPException

from loom.core.errors import (
    CodedError,
    InsufficientAuthentication,
    NotFound,
    RateLimited,
    Unauthenticated,
)
from loom.core.errors.codes import ErrorCode
from loom.core.tracing import set_trace_id
from loom.http.asgi import ErrorField
from loom.rest.event import RestEvent
from tests.helpers.served_error import ServedError

_FIXED_500 = "An unexpected error occurred"
_STEP_UP = (
    'Bearer error="insufficient_user_authentication", error_description="Step up.", '
    'max_age="300", acr_values="urn:mfa"'
)


class _AppKey(StrEnum):
    TENANT = "tenant"


class _PublicDetail(CodedError):
    """Declares a 409 whose detail mixes plain, application and Loom key objects."""

    http_status = 409

    def __init__(self) -> None:
        super().__init__("locked", code=ErrorCode.CONFLICT)

    def public_detail(self) -> Mapping[str, Any]:
        return {"hint": "retry", _AppKey.TENANT: "acme", ErrorField.REASON: "held"}


class _CollidingDetail(NotFound):
    def public_detail(self) -> Mapping[str, Any]:
        return {"entity": "replaced"}


class _RaisingDetail(CodedError):
    def __init__(self) -> None:
        super().__init__("raising", code=ErrorCode.CONFLICT)

    def public_detail(self) -> Mapping[str, Any]:
        raise ValueError("boom")


class _NonMappingDetail(_RaisingDetail):
    def public_detail(self) -> Any:
        return None


class _InvalidStatus(_RaisingDetail):
    http_status = 200

    def public_detail(self) -> Mapping[str, Any]:
        return {}


_ORDER = (
    ("ErrorField", "code"),
    ("ErrorField", "message"),
    ("ErrorField", "trace_id"),
)
_FALLBACK_BODY = (
    b'{"detail":{"trace_id":"equivalence-trace","code":"%s",'
    b'"message":"An unexpected error occurred"}}'
)
_MISDECLARED = {
    "colliding-key": (_CollidingDetail("User", id=1), b"not_found"),
    "raising-detail": (_RaisingDetail(), b"conflict"),
    "non-mapping-detail": (_NonMappingDetail(), b"conflict"),
    "invalid-status": (_InvalidStatus(), b"conflict"),
}
_CASES = [
    pytest.param(
        NotFound("User", id=1),
        HTTPStatus.NOT_FOUND,
        None,
        (*_ORDER, ("ErrorField", "entity"), ("ErrorField", "id")),
        b'{"detail":{"trace_id":"equivalence-trace","code":"not_found",'
        b'"message":"User with id=1 not found","entity":"User","id":1}}',
        id="typed",
    ),
    pytest.param(
        _PublicDetail(),
        HTTPStatus.CONFLICT,
        None,
        (*_ORDER, ("str", "hint"), ("_AppKey", "tenant"), ("ErrorField", "reason")),
        b'{"detail":{"trace_id":"equivalence-trace","code":"conflict","message":"locked",'
        b'"hint":"retry","tenant":"acme","reason":"held"}}',
        id="public-detail",
    ),
    pytest.param(
        Unauthenticated(),
        HTTPStatus.UNAUTHORIZED,
        ("WWW-Authenticate", "Bearer"),
        _ORDER,
        b'{"detail":{"trace_id":"equivalence-trace","code":"unauthenticated",'
        b'"message":"Authentication required"}}',
        id="bearer-challenge",
    ),
    pytest.param(
        InsufficientAuthentication("Step up.", max_age=300, acr_values=("urn:mfa",)),
        HTTPStatus.UNAUTHORIZED,
        ("WWW-Authenticate", _STEP_UP),
        _ORDER,
        b'{"detail":{"trace_id":"equivalence-trace","code":"insufficient_authentication",'
        b'"message":"Step up."}}',
        id="step-up",
    ),
    pytest.param(
        RateLimited(1.2),
        HTTPStatus.TOO_MANY_REQUESTS,
        ("Retry-After", "2"),
        _ORDER,
        b'{"detail":{"trace_id":"equivalence-trace","code":"rate_limited",'
        b'"message":"Too many requests."}}',
        id="rate-limited",
    ),
    *(
        pytest.param(
            error,
            HTTPStatus.INTERNAL_SERVER_ERROR,
            None,
            _ORDER,
            _FALLBACK_BODY % code,
            id=name,
        )
        for name, (error, code) in _MISDECLARED.items()
    ),
]


class TestRawAsgiReply:
    @pytest.mark.parametrize(("error", "status", "challenge", "keys", "body"), _CASES)
    def test_status_headers_and_body_bytes_stay_the_same(
        self,
        served_error: ServedError,
        error: CodedError,
        status: HTTPStatus,
        challenge: tuple[str, str] | None,
        keys: tuple[tuple[str, str], ...],
        body: bytes,
    ) -> None:
        del keys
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
    @pytest.mark.parametrize(("error", "status", "challenge", "keys", "body"), _CASES)
    def test_a_registered_handler_sees_the_same_exception(
        self,
        served_error: ServedError,
        error: CodedError,
        status: HTTPStatus,
        challenge: tuple[str, str] | None,
        keys: tuple[tuple[str, str], ...],
        body: bytes,
    ) -> None:
        seen = served_error.handled(error)

        assert type(seen) is HTTPException
        assert type(seen.status_code) is HTTPStatus
        assert seen.status_code == status
        assert [(type(key).__name__, str(key)) for key in seen.detail] == list(keys)
        assert {str(key): value for key, value in seen.detail.items()} == json.loads(body)["detail"]
        assert seen.headers == (dict([challenge]) if challenge else None)
        assert seen.__cause__ is error

    def test_a_public_detail_changing_the_trace_id_is_seen_in_the_detail(
        self, served_error: ServedError
    ) -> None:
        """Declared change: the trace id is read when the detail is built, after the hook."""

        class _ChangesTrace(_PublicDetail):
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
        with caplog.at_level(logging.ERROR, logger="loom.rest.errors"):
            seen = served_error.handled(error)

        [record] = [r for r in caplog.records if r.name == "loom.rest.errors"]
        assert (record.levelno, record.getMessage(), record.exc_info is not None) == (
            logging.ERROR,
            RestEvent.HTTP_ERROR_MISDECLARED,
            True,
        )
        assert seen.detail[ErrorField.MESSAGE] == _FIXED_500
