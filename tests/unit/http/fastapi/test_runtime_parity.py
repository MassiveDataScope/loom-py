"""FastAPI and Lambda answer an application's declared HTTP error the same."""

from __future__ import annotations

import logging
from http import HTTPStatus

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from loom.composition import create_app
from loom.http.fastapi.runtime import FastAPIRuntime
from loom.serverless.aws.lambda_ import LambdaRuntime
from loom.serverless.aws.lambda_.triggers.http import LambdaHTTPHandler
from loom.testing import LambdaTestClient
from tests.unit.http.error_doubles import (
    FAILED_QUERY,
    FIXED_500,
    LEAKY,
    QUERY_MESSAGE,
    TRACE_ID,
    assert_misdeclaration_logged,
)
from tests.unit.http.fastapi.doubles import SourceProject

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


class TestDeclaredStatusAcrossRuntimes:
    def test_fastapi_and_lambda_answer_a_declared_error_the_same(
        self, source_project: SourceProject
    ) -> None:
        """Both transports serve the use case through the same mapper."""
        config = source_project("loom_declared_http", _APP_SOURCE)
        fastapi_app = create_app(config, runtime=FastAPIRuntime(), environment="test")
        handler = create_app(config, runtime=LambdaRuntime(), environment="test")
        assert isinstance(fastapi_app, FastAPI)
        assert isinstance(handler, LambdaHTTPHandler)
        expected = {
            "detail": {
                "trace_id": TRACE_ID,
                "code": "bad_gateway",
                "message": QUERY_MESSAGE,
                "failed": FAILED_QUERY,
            }
        }
        try:
            with (
                TestClient(fastapi_app) as fastapi_client,
                LambdaTestClient(handler) as lambda_client,
            ):
                headers = {"x-request-id": TRACE_ID}
                fastapi_reply = fastapi_client.get("/queries/tasar-venta", headers=headers)
                lambda_reply = lambda_client.get("/queries/tasar-venta", headers=headers)
            assert (fastapi_reply.status_code, fastapi_reply.json()) == (502, expected)
            assert (lambda_reply.status_code, lambda_reply.json()) == (502, expected)
        finally:
            handler.close()

    def test_fastapi_and_lambda_answer_a_misdeclared_error_as_json_500(
        self, source_project: SourceProject, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A bad declaration stays JSON, on both transports, and is logged once."""
        config = source_project("loom_misdeclared_http", _MISDECLARED_APP_SOURCE)
        fastapi_app = create_app(config, runtime=FastAPIRuntime(), environment="test")
        handler = create_app(config, runtime=LambdaRuntime(), environment="test")
        assert isinstance(fastapi_app, FastAPI)
        assert isinstance(handler, LambdaHTTPHandler)
        expected = {
            "detail": {
                "trace_id": TRACE_ID,
                "code": "bad_gateway",
                "message": FIXED_500,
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
                        reply = client.get(path, headers={"x-request-id": TRACE_ID})
                        assert reply.status_code == HTTPStatus.INTERNAL_SERVER_ERROR
                        assert reply.headers["content-type"].startswith("application/json")
                        assert reply.json() == expected
                        assert leak not in reply.text
                        assert LEAKY not in reply.text
                        assert_misdeclaration_logged(caplog, class_name, problem, leak, LEAKY)
        finally:
            handler.close()
