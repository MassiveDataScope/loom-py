"""An application ``CodedError`` may declare the HTTP answer the mapper sends."""

from __future__ import annotations

import importlib
import logging
import re
import sys
from collections.abc import Iterator, Mapping
from enum import StrEnum
from http import HTTPStatus
from pathlib import Path
from typing import Any

import pytest
import yaml
from fastapi import FastAPI
from fastapi.testclient import TestClient

from loom.composition import create_app
from loom.core.errors import (
    CodedError,
    Forbidden,
    NotFound,
    SystemError,
)
from loom.core.errors.codes import ErrorCode
from loom.core.tracing import get_trace_id
from loom.http.asgi import ErrorField, HttpErrorResponse
from loom.http.errors import HttpErrorMapper
from loom.http.event import HttpEvent, HttpKey
from loom.http.fastapi.runtime import FastAPIRuntime
from loom.serverless.aws.lambda_ import LambdaRuntime
from loom.serverless.aws.lambda_.triggers.http import LambdaHTTPHandler
from loom.testing import LambdaTestClient

_LEAKY = "postgresql://db.internal:5432/orders"
_QUERY_MESSAGE = "upstream refused the sale quote"
_FAILED_QUERY = "query/tasar-venta"
_FIXED_500 = "An unexpected error occurred"
_TRACE = "parity-trace-0001"
_NON_IDENTIFIER = re.compile(r"\W", re.ASCII)


class _QueryCode(StrEnum):
    BAD_GATEWAY = "bad_gateway"


class QueryFailed(CodedError):
    """The pricing query did not answer; the client may see which query."""

    http_status = HTTPStatus.BAD_GATEWAY
    public_message = True

    def __init__(self, message: str = _QUERY_MESSAGE, *, failed: str = _FAILED_QUERY) -> None:
        super().__init__(message, code=_QueryCode.BAD_GATEWAY)
        self.failed = failed

    def public_detail(self) -> Mapping[str, Any]:
        return {"failed": self.failed}


class _HiddenUpstream(CodedError):
    """A 502 whose message names a host and must stay off the wire."""

    http_status = HTTPStatus.BAD_GATEWAY

    def __init__(self) -> None:
        super().__init__(_LEAKY, code=_QueryCode.BAD_GATEWAY)

    def public_detail(self) -> Mapping[str, Any]:
        return {"failed": _FAILED_QUERY}


class _OverridesMessage(CodedError):
    """A 5xx that tries to replace the message loom writes."""

    public_message = True

    def __init__(self) -> None:
        super().__init__("leaked-message-host", code=ErrorCode.SYSTEM_ERROR)

    def public_detail(self) -> Mapping[str, Any]:
        return {"message": "leaked-field-value"}


class _OverridesEntity(NotFound):
    """A not-found that tries to replace the entity loom writes."""

    public_message = True

    def public_detail(self) -> Mapping[str, Any]:
        return {"entity": "leaked-field-value"}


class _MissingAndRefused(NotFound, Forbidden):
    """A not-found that is also a refusal, whose public detail repeats the refusal's reason."""

    public_message = True

    def __init__(self) -> None:
        CodedError.__init__(self, "User with id=1 not found", code=ErrorCode.NOT_FOUND)
        self.entity, self.id, self.reason, self.missing = "User", 1, "owner-only", ()

    def public_detail(self) -> Mapping[str, Any]:
        return {"reason": "leaked-field-value"}


def _assert_misdeclaration_logged(
    caplog: pytest.LogCaptureFixture, class_name: str, problem: str, *hidden: str
) -> None:
    records = [record for record in caplog.records if record.name == "loom.http.errors"]
    assert len(records) == 1
    record = records[0]
    assert record.levelno == logging.ERROR
    assert record.exc_info is not None
    assert record.msg == HttpEvent.HTTP_ERROR_MISDECLARED
    assert getattr(record, HttpKey.ERROR_CLASS) == class_name
    assert problem in str(record.exc_info[1])
    logged = f"{record.getMessage()} {record.exc_info[1]}"
    for secret in hidden:
        assert secret not in logged


class _RaisingDetail(CodedError):
    def __init__(self) -> None:
        super().__init__("secret-raise-host", code=ErrorCode.SYSTEM_ERROR)

    def public_detail(self) -> Mapping[str, Any]:
        raise RuntimeError("secret-raise-value")


class _NoneDetail(CodedError):
    def __init__(self) -> None:
        super().__init__("secret-none-host", code=ErrorCode.SYSTEM_ERROR)

    def public_detail(self) -> Mapping[str, Any]:
        result: Any = None
        return result


class _ShiftingKeys(Mapping[str, Any]):
    """A mapping that yields ``hint`` on its first iteration and ``message`` after."""

    def __init__(self) -> None:
        self._reads = 0

    def __iter__(self) -> Iterator[str]:
        self._reads += 1
        return iter(["hint"] if self._reads == 1 else ["message"])

    def __len__(self) -> int:
        return 1

    def __getitem__(self, key: str) -> str:
        return "visible"


class _ShiftingDetail(CodedError):
    def __init__(self) -> None:
        super().__init__("shifting", code=ErrorCode.CONFLICT)

    def public_detail(self) -> Mapping[str, Any]:
        return _ShiftingKeys()


class _HintedKeys(Iterator[str]):
    """Yields ``message``; its length hint asks the mapping for its length."""

    def __init__(self, mapping: Mapping[str, Any]) -> None:
        self._mapping = mapping
        self._keys = iter(["message"])

    def __next__(self) -> str:
        return next(self._keys)

    def __length_hint__(self) -> int:
        return len(self._mapping)


class _RaisingReservedValue(Mapping[str, Any]):
    """A mapping whose reserved ``message`` value raises when read, even through a length."""

    def __iter__(self) -> Iterator[str]:
        return _HintedKeys(self)

    def __len__(self) -> int:
        return sum(1 for _ in self.items())

    def __getitem__(self, key: str) -> str:
        raise RuntimeError("secret-value-read")


class _ReservedRaisingDetail(CodedError):
    def __init__(self) -> None:
        super().__init__("reserved-raising", code=ErrorCode.CONFLICT)

    def public_detail(self) -> Mapping[str, Any]:
        return _RaisingReservedValue()


_APP_SOURCE = '''\
"""Application that answers a failed pricing query with its own HTTP declaration."""

from __future__ import annotations

from enum import StrEnum
from http import HTTPStatus
from typing import Any

from loom.core.errors import CodedError
from loom.core.model import BaseModel, ColumnField
from loom.core.use_case.use_case import UseCase
from loom.rest.model import RestInterface, RestRoute


class Record(BaseModel):
    __tablename__ = "declared_http_records"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    name: str = ColumnField(length=50)


class QueryCode(StrEnum):
    BAD_GATEWAY = "bad_gateway"


class QueryFailed(CodedError):
    http_status = HTTPStatus.BAD_GATEWAY
    public_message = True

    def __init__(self) -> None:
        super().__init__("upstream refused the sale quote", code=QueryCode.BAD_GATEWAY)

    def public_detail(self) -> dict[str, str]:
        return {"failed": "query/tasar-venta"}


class TasarVenta(UseCase[Record, str]):
    async def execute(self) -> str:
        raise QueryFailed()


class QueryInterface(RestInterface[str]):
    prefix = "/queries"
    routes = (RestRoute(use_case=TasarVenta, method="GET", path="/tasar-venta"),)
'''


def _write_project(
    directory: Path, *, source: str = _APP_SOURCE, slug: str = "declared_http"
) -> tuple[str, str]:
    module = f"loom_{slug}_{_NON_IDENTIFIER.sub('_', directory.name)}"
    package = directory / module
    package.mkdir()
    (package / "__init__.py").write_text(source, encoding="utf-8")
    config: dict[str, Any] = {
        "app": {
            "name": "declared-http",
            "code_path": ".",
            "packages": [module],
        },
        "stores": {
            "default": {"backend": "sqlalchemy", "url": "sqlite+aiosqlite:///"},
            "settings": {"cursors": {"signing": "ephemeral"}},
        },
    }
    path = directory / "app.yaml"
    path.write_text(yaml.safe_dump(config), encoding="utf-8")
    return str(path), module


_MISDECLARED_APP_SOURCE = '''\
"""Application whose declared errors are not publishable."""

from __future__ import annotations

from enum import StrEnum
from typing import Any

from loom.core.errors import CodedError
from loom.core.model import BaseModel, ColumnField
from loom.core.use_case.use_case import UseCase
from loom.rest.model import RestInterface, RestRoute


class Record(BaseModel):
    __tablename__ = "misdeclared_http_records"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    name: str = ColumnField(length=50)


class QueryCode(StrEnum):
    BAD_GATEWAY = "bad_gateway"


class CollidingQuery(CodedError):
    public_message = True

    def __init__(self) -> None:
        super().__init__("postgresql://db.internal:5432/orders", code=QueryCode.BAD_GATEWAY)

    def public_detail(self) -> dict[str, str]:
        return {"message": "LEAKED-COLLISION"}


class BadStatusQuery(CodedError):
    http_status = 200
    public_message = True

    def __init__(self) -> None:
        super().__init__("postgresql://db.internal:5432/orders", code=QueryCode.BAD_GATEWAY)

    def public_detail(self) -> dict[str, str]:
        return {"failed": "LEAKED-STATUS"}


class RaisingDetailQuery(CodedError):
    def __init__(self) -> None:
        super().__init__("postgresql://db.internal:5432/orders", code=QueryCode.BAD_GATEWAY)

    def public_detail(self) -> dict[str, str]:
        raise RuntimeError("LEAKED-RAISE")


class Collide(UseCase[Record, str]):
    async def execute(self) -> str:
        raise CollidingQuery()


class RaisingDetail(UseCase[Record, str]):
    async def execute(self) -> str:
        raise RaisingDetailQuery()


class BadStatus(UseCase[Record, str]):
    async def execute(self) -> str:
        raise BadStatusQuery()


class QueryInterface(RestInterface[str]):
    prefix = "/queries"
    routes = (
        RestRoute(use_case=Collide, method="GET", path="/collide"),
        RestRoute(use_case=BadStatus, method="GET", path="/bad-status"),
        RestRoute(use_case=RaisingDetail, method="GET", path="/raising-detail"),
    )
'''

_MISDECLARED = (
    ("/queries/collide", "LEAKED-COLLISION", "CollidingQuery", "public_detail"),
    ("/queries/bad-status", "LEAKED-STATUS", "BadStatusQuery", "http_status"),
    ("/queries/raising-detail", "LEAKED-RAISE", "RaisingDetailQuery", "public_detail"),
)


class TestDeclaredPublicErrorBody:
    def test_the_detail_is_keyed_by_error_field(self) -> None:
        """Every key of a mapped detail is an ``ErrorField`` member."""
        detail = HttpErrorMapper().response_for(NotFound("User", id=1)).detail()

        assert {type(key) for key in detail} == {ErrorField}

    @pytest.mark.parametrize("module", ["loom.http.errors", "loom.rest.constants"])
    def test_error_field_is_gone_from_its_former_homes(self, module: str) -> None:
        """``ErrorField`` lives in ``loom.http.asgi`` alone; no REST module re-exports it."""
        assert not hasattr(importlib.import_module(module), "ErrorField")

    def test_a_query_failure_answers_502_with_exactly_its_public_fields(self) -> None:
        """The real case: 502, the error's own text, and the failed query name."""
        response = HttpErrorMapper().response_for(QueryFailed())

        assert response.status == HTTPStatus.BAD_GATEWAY
        assert response.detail() == {
            "code": "bad_gateway",
            "message": _QUERY_MESSAGE,
            "failed": _FAILED_QUERY,
            "trace_id": get_trace_id(),
        }

    def test_a_5xx_keeps_the_fixed_message_when_public_message_is_off(self) -> None:
        """Extra fields are public; the message is not, unless the error opts in."""
        response = HttpErrorMapper().response_for(_HiddenUpstream())

        assert response.status == HTTPStatus.BAD_GATEWAY
        assert response.detail() == {
            "code": "bad_gateway",
            "message": _FIXED_500,
            "failed": _FAILED_QUERY,
            "trace_id": get_trace_id(),
        }

    def test_a_5xx_shows_its_own_message_when_public_message_is_on(self) -> None:
        error = _HiddenUpstream()
        error.public_message = True

        detail = HttpErrorMapper().response_for(error).detail()

        assert detail["message"] == _LEAKY

    def test_a_public_field_the_mapper_did_not_set_is_kept(self) -> None:
        """``entity`` is loom's only when this response already carries it."""

        class _NamesTheQuery(SystemError):
            def __init__(self) -> None:
                super().__init__("down")

            def public_detail(self) -> Mapping[str, Any]:
                return {"entity": "Query"}

        detail = HttpErrorMapper().response_for(_NamesTheQuery()).detail()

        assert detail == {
            "code": "system_error",
            "message": _FIXED_500,
            "trace_id": get_trace_id(),
            "entity": "Query",
        }

    def test_a_truthy_non_bool_public_message_keeps_the_fixed_5xx_message(self) -> None:
        class _Declared(CodedError):
            http_status = HTTPStatus.BAD_GATEWAY

            def __init__(self) -> None:
                super().__init__("secret-host", code=ErrorCode.SYSTEM_ERROR)

        error = _Declared()
        flag: Any = "no"
        error.public_message = flag

        assert HttpErrorMapper().response_for(error).detail()["message"] == _FIXED_500


class TestMisdeclaredHttpStatus:
    @staticmethod
    def _assert_internal_fallback(response: HttpErrorResponse, expected_code: str) -> None:
        assert (response.status, response.headers, response.detail()) == (
            500,
            (),
            {"code": expected_code, "message": _FIXED_500, "trace_id": get_trace_id()},
        )

    @pytest.mark.parametrize(
        "error",
        [_OverridesMessage(), _OverridesEntity("User", id=1), _MissingAndRefused()],
        ids=["message", "entity", "second-typed-field"],
    )
    def test_a_public_detail_that_overrides_a_mapper_field_answers_500(
        self, error: CodedError, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A colliding key is logged and dropped; the client gets the fixed 500."""
        with caplog.at_level(logging.ERROR, logger="loom.http.errors"):
            response = HttpErrorMapper().response_for(error)

        self._assert_internal_fallback(response, error.code)
        _assert_misdeclaration_logged(
            caplog,
            type(error).__qualname__,
            "public_detail",
            "leaked-field-value",
            "leaked-message-host",
        )

    def test_a_reserved_key_is_refused_before_its_value_is_read(self) -> None:
        response = HttpErrorMapper().response_for(_ReservedRaisingDetail())

        self._assert_internal_fallback(response, "conflict")

    def test_a_public_detail_is_read_once(self) -> None:
        """The checked keys are the sent keys, even if the mapping changes between reads."""
        response = HttpErrorMapper().response_for(_ShiftingDetail())

        assert response.fields == (("hint", "visible"),)

    @pytest.mark.parametrize(
        "error", [_RaisingDetail(), _NoneDetail()], ids=["raises", "not-a-mapping"]
    )
    def test_a_broken_public_detail_answers_the_internal_error(
        self, error: CodedError, caplog: pytest.LogCaptureFixture
    ) -> None:
        with caplog.at_level(logging.ERROR, logger="loom.http.errors"):
            response = HttpErrorMapper().response_for(error)

        self._assert_internal_fallback(response, error.code)
        _assert_misdeclaration_logged(
            caplog, type(error).__qualname__, "public_detail", "secret-raise-value"
        )

    @pytest.mark.parametrize(
        "status",
        [200, 308, 499, 600, 700, True, "502", 502.0],
        ids=["200", "308", "499", "600", "700", "bool", "str", "float"],
    )
    def test_an_invalid_http_status_answers_the_internal_error(
        self, status: object, caplog: pytest.LogCaptureFixture
    ) -> None:
        class _Declared(CodedError):
            public_message = True

            def __init__(self) -> None:
                super().__init__("secret-status-host", code=ErrorCode.SYSTEM_ERROR)

            def public_detail(self) -> Mapping[str, Any]:
                return {"failed": "secret-status-field"}

        error = _Declared()
        declared: Any = status
        error.http_status = declared
        with caplog.at_level(logging.ERROR, logger="loom.http.errors"):
            response = HttpErrorMapper().response_for(error)

        self._assert_internal_fallback(response, error.code)
        _assert_misdeclaration_logged(
            caplog,
            type(error).__qualname__,
            "http_status",
            "secret-status-host",
            "secret-status-field",
        )


class TestDeclaredStatusAcceptance:
    def test_a_bare_status_int_is_accepted(self) -> None:
        """``http_status = 502`` type-checks as ``int`` and is ``HTTPStatus.BAD_GATEWAY``."""

        class _Declared(CodedError):
            http_status = 502

            def __init__(self) -> None:
                super().__init__("no", code=ErrorCode.SYSTEM_ERROR)

        response = HttpErrorMapper().response_for(_Declared())

        assert response.status is HTTPStatus.BAD_GATEWAY
        assert response.detail() == {
            "code": ErrorCode.SYSTEM_ERROR,
            "message": _FIXED_500,
            "trace_id": get_trace_id(),
        }

    def test_a_bare_401_is_the_unauthorized_status(self) -> None:
        """Normalising matters: the challenge compares with ``is``, not equality."""

        class _Declared(CodedError):
            http_status = 401

            def __init__(self) -> None:
                super().__init__("sign in", code=ErrorCode.SYSTEM_ERROR)

        response = HttpErrorMapper().response_for(_Declared())

        assert response.status is HTTPStatus.UNAUTHORIZED
        assert response.headers == (("WWW-Authenticate", "Bearer"),)
        assert response.detail()["message"] == "sign in"

    @pytest.mark.parametrize("status", [400, 451, 511])
    def test_the_registered_4xx_and_5xx_bounds_are_accepted(self, status: int) -> None:
        class _Declared(CodedError):
            def __init__(self) -> None:
                super().__init__("bound", code=ErrorCode.SYSTEM_ERROR)

        error = _Declared()
        error.http_status = status

        assert HttpErrorMapper().response_for(error).status is HTTPStatus(status)

    def test_an_instance_may_declare_the_status_and_the_public_message(self) -> None:
        error = SystemError(_QUERY_MESSAGE, code=ErrorCode.SYSTEM_ERROR)
        error.http_status = HTTPStatus.BAD_GATEWAY
        error.public_message = True

        response = HttpErrorMapper().response_for(error)

        assert response.status == HTTPStatus.BAD_GATEWAY
        assert response.detail()["message"] == _QUERY_MESSAGE


class TestDeclaredStatusAcrossRuntimes:
    def test_fastapi_and_lambda_answer_a_declared_error_the_same(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Both transports serve the use case through the same mapper."""
        config, module = _write_project(tmp_path)
        monkeypatch.syspath_prepend(str(tmp_path.resolve()))
        fastapi_app = create_app(config, runtime=FastAPIRuntime(), environment="test")
        handler = create_app(config, runtime=LambdaRuntime(), environment="test")
        assert isinstance(fastapi_app, FastAPI)
        assert isinstance(handler, LambdaHTTPHandler)
        expected = {
            "detail": {
                "trace_id": _TRACE,
                "code": "bad_gateway",
                "message": _QUERY_MESSAGE,
                "failed": _FAILED_QUERY,
            }
        }
        try:
            with (
                TestClient(fastapi_app) as fastapi_client,
                LambdaTestClient(handler) as lambda_client,
            ):
                headers = {"x-request-id": _TRACE}
                fastapi_reply = fastapi_client.get("/queries/tasar-venta", headers=headers)
                lambda_reply = lambda_client.get("/queries/tasar-venta", headers=headers)
            assert (fastapi_reply.status_code, fastapi_reply.json()) == (502, expected)
            assert (lambda_reply.status_code, lambda_reply.json()) == (502, expected)
        finally:
            handler.close()
            sys.modules.pop(module, None)

    def test_fastapi_and_lambda_answer_a_misdeclared_error_as_json_500(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A bad declaration stays JSON, on both transports, and is logged once."""
        config, module = _write_project(
            tmp_path, source=_MISDECLARED_APP_SOURCE, slug="misdeclared_http"
        )
        monkeypatch.syspath_prepend(str(tmp_path.resolve()))
        fastapi_app = create_app(config, runtime=FastAPIRuntime(), environment="test")
        handler = create_app(config, runtime=LambdaRuntime(), environment="test")
        assert isinstance(fastapi_app, FastAPI)
        assert isinstance(handler, LambdaHTTPHandler)
        expected = {
            "detail": {
                "trace_id": _TRACE,
                "code": "bad_gateway",
                "message": _FIXED_500,
            }
        }
        try:
            with (
                TestClient(fastapi_app) as fastapi_client,
                LambdaTestClient(handler) as lambda_client,
                caplog.at_level(logging.ERROR, logger="loom.http.errors"),
            ):
                for client in (fastapi_client, lambda_client):
                    for path, leak, class_name, problem in _MISDECLARED:
                        caplog.clear()
                        reply = client.get(path, headers={"x-request-id": _TRACE})
                        assert reply.status_code == HTTPStatus.INTERNAL_SERVER_ERROR
                        assert reply.headers["content-type"].startswith("application/json")
                        assert reply.json() == expected
                        assert leak not in reply.text
                        assert _LEAKY not in reply.text
                        _assert_misdeclaration_logged(caplog, class_name, problem, leak, _LEAKY)
        finally:
            handler.close()
            sys.modules.pop(module, None)
