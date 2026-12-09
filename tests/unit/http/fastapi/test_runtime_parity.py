"""FastAPI and Lambda answer an application's declared HTTP error the same."""

from __future__ import annotations

import logging
from contextlib import closing
from http import HTTPStatus

import pytest
from fastapi import FastAPI

from loom.composition import create_app
from loom.http.event import HttpEvent, HttpKey
from loom.http.fastapi.runtime import FastAPIRuntime
from loom.serverless.aws.lambda_ import LambdaRuntime
from loom.serverless.aws.lambda_.triggers.http import LambdaHTTPHandler
from tests.helpers.asgi import TRACE_ID
from tests.helpers.composition import ProjectFactory
from tests.helpers.loggers import CapturedLog
from tests.unit.http.error_doubles import FAILED_QUERY, FIXED_500, LEAKY, QUERY_MESSAGE
from tests.unit.http.fastapi.doubles import ServeSource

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


class TestDeclaredStatusAcrossRuntimes:
    def test_create_app_builds_a_fastapi_app(self, fixture_project: ProjectFactory) -> None:
        app = create_app(
            fixture_project(source=_APP_SOURCE), runtime=FastAPIRuntime(), environment="test"
        )

        assert isinstance(app, FastAPI)

    def test_create_app_builds_a_lambda_handler(self, fixture_project: ProjectFactory) -> None:
        config = fixture_project(source=_APP_SOURCE)

        with closing(create_app(config, runtime=LambdaRuntime(), environment="test")) as handler:
            assert isinstance(handler, LambdaHTTPHandler)

    def test_a_declared_error_is_answered_through_the_mapper(self, serve: ServeSource) -> None:
        client = serve(_APP_SOURCE)

        reply = client.get("/queries/tasar-venta", headers={"x-request-id": TRACE_ID})

        assert (reply.status_code, reply.json()) == (
            502,
            {
                "detail": {
                    "trace_id": TRACE_ID,
                    "code": "bad_gateway",
                    "message": QUERY_MESSAGE,
                    "failed": FAILED_QUERY,
                }
            },
        )

    @pytest.mark.parametrize(
        ("path", "leak", "class_name", "problem"),
        [
            ("/queries/collide", "LEAKED-COLLISION", "CollidingQuery", "public_detail"),
            ("/queries/bad-status", "LEAKED-STATUS", "BadStatusQuery", "http_status"),
            ("/queries/raising-detail", "LEAKED-RAISE", "RaisingDetailQuery", "public_detail"),
        ],
        ids=["colliding-key", "bad-status", "raising-detail"],
    )
    def test_a_misdeclared_error_is_a_logged_json_500(
        self,
        serve: ServeSource,
        misdeclaration_log: CapturedLog,
        caplog: pytest.LogCaptureFixture,
        path: str,
        leak: str,
        class_name: str,
        problem: str,
    ) -> None:
        """A bad declaration stays JSON, on both transports, and is logged once."""
        client = serve(_MISDECLARED_APP_SOURCE)
        caplog.clear()

        with caplog.at_level(logging.ERROR, logger="loom.http.errors"):
            reply = client.get(path, headers={"x-request-id": TRACE_ID})

        assert reply.status_code == HTTPStatus.INTERNAL_SERVER_ERROR
        assert reply.headers["content-type"].startswith("application/json")
        assert reply.json() == {
            "detail": {"trace_id": TRACE_ID, "code": "bad_gateway", "message": FIXED_500}
        }
        assert leak not in reply.text
        assert LEAKY not in reply.text
        assert misdeclaration_log.messages == [HttpEvent.HTTP_ERROR_MISDECLARED]
        assert misdeclaration_log.levels(HttpEvent.HTTP_ERROR_MISDECLARED) == [logging.ERROR]
        assert None not in misdeclaration_log.exception_types(HttpEvent.HTTP_ERROR_MISDECLARED)
        assert misdeclaration_log.named(HttpEvent.HTTP_ERROR_MISDECLARED) == [
            {HttpKey.ERROR_CLASS: class_name}
        ]
        [raised] = misdeclaration_log.exception_messages(HttpEvent.HTTP_ERROR_MISDECLARED)
        assert problem in raised
        assert leak not in f"{misdeclaration_log.rendered_text} {raised}"
        assert LEAKY not in f"{misdeclaration_log.rendered_text} {raised}"
