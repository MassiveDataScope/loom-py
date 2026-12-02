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
from loom.http.asgi import ErrorField
from loom.rest.event import RestEvent
from tests.unit.rest._error_wire import TRACE_ID, handled_exception, raw_reply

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


def _case(
    error: CodedError,
    status: HTTPStatus,
    *,
    challenge: tuple[str, str] | None = None,
    keys: tuple[tuple[str, str], ...],
    body: bytes,
) -> Any:
    return pytest.param(error, status, challenge, keys, body, id=type(error).__name__)


_ORDER = (
    ("ErrorField", "code"),
    ("ErrorField", "message"),
    ("ErrorField", "trace_id"),
)
_FALLBACK_BODY = (
    b'{"detail":{"trace_id":"equivalence-trace","code":"%s",'
    b'"message":"An unexpected error occurred"}}'
)
_CASES = [
    _case(
        NotFound("User", id=1),
        HTTPStatus.NOT_FOUND,
        keys=(*_ORDER, ("ErrorField", "entity"), ("ErrorField", "id")),
        body=b'{"detail":{"trace_id":"equivalence-trace","code":"not_found",'
        b'"message":"User with id=1 not found","entity":"User","id":1}}',
    ),
    _case(
        _PublicDetail(),
        HTTPStatus.CONFLICT,
        keys=(
            *_ORDER,
            ("str", "hint"),
            ("_AppKey", "tenant"),
            ("ErrorField", "reason"),
        ),
        body=b'{"detail":{"trace_id":"equivalence-trace","code":"conflict","message":"locked",'
        b'"hint":"retry","tenant":"acme","reason":"held"}}',
    ),
    _case(
        Unauthenticated(),
        HTTPStatus.UNAUTHORIZED,
        challenge=("WWW-Authenticate", "Bearer"),
        keys=_ORDER,
        body=b'{"detail":{"trace_id":"equivalence-trace","code":"unauthenticated",'
        b'"message":"Authentication required"}}',
    ),
    _case(
        InsufficientAuthentication("Step up.", max_age=300, acr_values=("urn:mfa",)),
        HTTPStatus.UNAUTHORIZED,
        challenge=("WWW-Authenticate", _STEP_UP),
        keys=_ORDER,
        body=b'{"detail":{"trace_id":"equivalence-trace","code":"insufficient_authentication",'
        b'"message":"Step up."}}',
    ),
    _case(
        RateLimited(1.2),
        HTTPStatus.TOO_MANY_REQUESTS,
        challenge=("Retry-After", "2"),
        keys=_ORDER,
        body=b'{"detail":{"trace_id":"equivalence-trace","code":"rate_limited",'
        b'"message":"Too many requests."}}',
    ),
    _case(
        _CollidingDetail("User", id=1),
        HTTPStatus.INTERNAL_SERVER_ERROR,
        keys=_ORDER,
        body=_FALLBACK_BODY % b"not_found",
    ),
    _case(
        _RaisingDetail(),
        HTTPStatus.INTERNAL_SERVER_ERROR,
        keys=_ORDER,
        body=_FALLBACK_BODY % b"conflict",
    ),
    _case(
        _NonMappingDetail(),
        HTTPStatus.INTERNAL_SERVER_ERROR,
        keys=_ORDER,
        body=_FALLBACK_BODY % b"conflict",
    ),
    _case(
        _InvalidStatus(),
        HTTPStatus.INTERNAL_SERVER_ERROR,
        keys=_ORDER,
        body=_FALLBACK_BODY % b"conflict",
    ),
]
_MISDECLARED = [
    pytest.param(case.values[0], id=case.id)
    for case in _CASES
    if case.values[1] is HTTPStatus.INTERNAL_SERVER_ERROR
]


class TestRawAsgiReply:
    @pytest.mark.parametrize(("error", "status", "challenge", "keys", "body"), _CASES)
    def test_status_headers_and_body_bytes_stay_the_same(
        self,
        error: CodedError,
        status: HTTPStatus,
        challenge: tuple[str, str] | None,
        keys: tuple[tuple[str, str], ...],
        body: bytes,
    ) -> None:
        del keys
        extra = [(challenge[0].lower().encode(), challenge[1].encode())] if challenge else []

        assert raw_reply(error) == (
            status,
            [
                *extra,
                (b"content-length", str(len(body)).encode()),
                (b"content-type", b"application/json"),
                (b"x-request-id", TRACE_ID.encode()),
            ],
            body,
        )


class TestHandlerObservation:
    @pytest.mark.parametrize(("error", "status", "challenge", "keys", "body"), _CASES)
    def test_a_registered_handler_sees_the_same_exception(
        self,
        error: CodedError,
        status: HTTPStatus,
        challenge: tuple[str, str] | None,
        keys: tuple[tuple[str, str], ...],
        body: bytes,
    ) -> None:
        seen = handled_exception(error)

        assert type(seen) is HTTPException
        assert type(seen.status_code) is HTTPStatus
        assert seen.status_code == status
        assert [(type(key).__name__, str(key)) for key in seen.detail] == list(keys)
        assert {str(key): value for key, value in seen.detail.items()} == json.loads(body)["detail"]
        assert seen.headers == (dict([challenge]) if challenge else None)
        assert seen.__cause__ is error


class TestMisdeclaration:
    @pytest.mark.parametrize("error", _MISDECLARED)
    def test_the_fixed_500_is_logged_once_with_the_failure(
        self, error: CodedError, caplog: pytest.LogCaptureFixture
    ) -> None:
        with caplog.at_level(logging.ERROR, logger="loom.rest.errors"):
            seen = handled_exception(error)

        [record] = [r for r in caplog.records if r.name == "loom.rest.errors"]
        assert (record.levelno, record.getMessage(), record.exc_info is not None) == (
            logging.ERROR,
            RestEvent.HTTP_ERROR_MISDECLARED,
            True,
        )
        assert seen.detail[ErrorField.MESSAGE] == _FIXED_500
