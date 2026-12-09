"""The ASGI edge of every HTTP surface: trace ids, the body cap and its reply.

Each test pins one way a request used to reach further than it should: an
unbounded body, or a trace identifier the caller wrote themselves.
"""

from __future__ import annotations

from typing import Any

import msgspec
import pytest
from fastapi.testclient import TestClient

from loom.core.tracing import get_trace_id
from loom.http.asgi import (
    DEFAULT_MAX_BODY_BYTES,
    BodySizeLimitMiddleware,
    HttpErrorResponse,
    RequestBodyLimit,
    TraceIdMiddleware,
    _extract_header,
)
from loom.testing import make
from tests.helpers.asgi import AsgiRecorder, http_scope, ok_app
from tests.helpers.loggers import CapturingHandler
from tests.unit.http.doubles import AsgiClient, EchoApp, StreamedRequest, TraceCapturingApp

_TRACE_HEADER = "x-request-id"


class TestRequestBodySize:
    def test_a_declared_oversized_body_is_refused_with_the_standard_413(
        self, echo_app: EchoApp
    ) -> None:
        """The Content-Length fast path answers with code, message and trace id."""
        client = TestClient(echo_app(64), raise_server_exceptions=False)
        response = client.post("/echo", json={"blob": "x" * 4096})
        detail = response.json()["detail"]
        assert (response.status_code, detail["code"], set(detail)) == (
            413,
            "payload_too_large",
            {"code", "message", "trace_id"},
        )

    async def test_the_raw_413_carries_a_plain_int_status_and_json_body(self) -> None:
        """The ASGI start message carries the int ``413`` the protocol specifies."""
        recorder = AsgiRecorder()

        await HttpErrorResponse.payload_too_large(64).send(recorder.send)

        start, body = recorder.sent
        assert (type(start["status"]), start["status"]) == (int, 413)
        assert msgspec.json.decode(body["body"])["detail"]["code"] == "payload_too_large"

    async def test_a_chunked_body_is_cut_when_it_crosses_the_cap(
        self, echo_app: EchoApp, asgi_client: AsgiClient
    ) -> None:
        """A lying or absent Content-Length must not buy unbounded memory."""

        async def _endless() -> Any:
            for _ in range(1000):
                yield b"x" * 1024

        async with asgi_client(echo_app(4096), raise_app_exceptions=False) as client:
            response = await client.post("/echo", content=_endless())

        assert response.status_code == 413

    def test_a_body_within_the_cap_is_served_normally(self, echo_app: EchoApp) -> None:
        """The cap is a ceiling, not a policy change for ordinary requests."""
        client = TestClient(echo_app(DEFAULT_MAX_BODY_BYTES))
        response = client.post("/echo", json={"blob": "x" * 10})
        assert response.json() == {"size": 10}

    async def test_non_http_scopes_pass_through_the_body_cap(self) -> None:
        """Lifespan and websocket scopes carry no body to measure."""
        middleware = BodySizeLimitMiddleware(ok_app, max_bytes=1)

        recorder = AsgiRecorder()
        await recorder.call(middleware, {"type": "lifespan"})

        assert recorder.statuses == [200]

    @pytest.mark.parametrize(
        ("max_bytes", "headers"),
        [
            (8, [(b"content-length", b"\x1c9")]),
            (8, [(b"content-length", "\uff19".encode())]),
            (-1, []),
            (1 << 16000, []),
        ],
        ids=[
            "control-char-before-digit",
            "fullwidth-digit",
            "negative-cap-without-a-read",
            "cap-too-long-to-print",
        ],
    )
    async def test_the_route_answers_when_no_read_crossed_the_limit(
        self, max_bytes: int, headers: list[tuple[bytes, bytes]]
    ) -> None:
        """A header ``int`` cannot read, or a cap no received byte crossed, refuses nothing."""
        middleware = BodySizeLimitMiddleware(ok_app, max_bytes=max_bytes)

        recorder = AsgiRecorder()
        await recorder.call(middleware, http_scope(headers=headers))

        assert recorder.statuses == [200]


class TestRequestBodyLimit:
    @pytest.mark.parametrize(
        ("chunks", "content_length", "expected"),
        [
            ([b"x"], "9", (None, 2)),
            ([b"xxxx"] * 5, "1", (None, 3)),
            ([b"xxxx", b"xxxx"], "abc", (b"x" * 8, 0)),
        ],
        ids=[
            "declared-before-read",
            "counted-at-the-crossing-chunk",
            "at-the-limit-unusable-header",
        ],
    )
    async def test_the_read_stops_where_the_limit_decides(
        self,
        chunks: list[bytes],
        content_length: str,
        expected: tuple[bytes | None, int],
        streamed_request: StreamedRequest,
    ) -> None:
        """Refused unread when declared over, cut at the crossing chunk, whole at the limit."""
        request, unread = streamed_request(chunks, content_length)

        body = await make(RequestBodyLimit, max_bytes=8).read(request)

        assert (body, len(unread)) == expected


class TestClientTraceId:
    def test_a_well_formed_client_trace_id_is_honoured(self, trace_client: TestClient) -> None:
        """Correlating with an upstream system is the point of accepting the header."""
        response = trace_client.get("/trace", headers={_TRACE_HEADER: "req-42_ab.cd"})
        assert response.json()["trace_id"] == "req-42_ab.cd"

    @pytest.mark.parametrize(
        "candidate",
        ["<script>alert(1)</script>", "a" * 129, "with space", "new\nline"],
        ids=["markup", "too-long", "space", "newline"],
    )
    def test_a_forged_trace_id_is_replaced_by_a_generated_one(
        self, candidate: str, trace_client: TestClient
    ) -> None:
        """The trace id reaches every log line: a caller must not be able to write it."""
        response = trace_client.get("/trace", headers={_TRACE_HEADER: candidate})
        assert response.json()["trace_id"] != candidate

    async def test_a_non_ascii_trace_id_is_replaced(self) -> None:
        app = TraceCapturingApp()
        scope = http_scope(headers=[(_TRACE_HEADER.encode(), "unicóde".encode())])

        await AsgiRecorder().call(TraceIdMiddleware(app), scope)

        assert app.seen_trace_id not in (None, "unicóde")

    def test_a_rejected_trace_id_is_not_echoed_in_the_response_header(
        self, trace_client: TestClient
    ) -> None:
        """The response header must carry the accepted id, not the caller's."""
        response = trace_client.get("/trace", headers={_TRACE_HEADER: "bad value"})
        assert response.headers[_TRACE_HEADER] != "bad value"


class TestExtractHeader:
    @pytest.mark.parametrize(
        ("key", "header", "expected"),
        [
            pytest.param(b"x-request-id", b"abc123", "abc123", id="returns_value_when_present"),
            pytest.param(b"X-Request-ID", b"tid", "tid", id="case_insensitive_key"),
        ],
    )
    def test_returns_value_when_present(self, key: bytes, header: bytes, expected: str) -> None:
        headers = [(key, header)]
        assert _extract_header(headers, b"x-request-id") == expected

    def test_returns_none_when_absent(self) -> None:
        assert _extract_header([], b"x-request-id") is None

    def test_returns_none_for_empty_value(self) -> None:
        headers = [(b"x-request-id", b"  ")]
        assert _extract_header(headers, b"x-request-id") is None


class TestTraceIdMiddlewarePassThrough:
    async def test_non_http_scope_passed_through(self) -> None:
        called: list[bool] = []

        async def inner_app(scope: Any, receive: Any, send: Any) -> None:
            called.append(True)

        mw = TraceIdMiddleware(inner_app)
        await AsgiRecorder().call(mw, {"type": "lifespan"})
        assert called == [True]

    async def test_non_http_does_not_set_trace_id(self) -> None:
        async def inner_app(scope: Any, receive: Any, send: Any) -> None:
            pass

        mw = TraceIdMiddleware(inner_app)
        await AsgiRecorder().call(mw, {"type": "lifespan"})
        assert get_trace_id() is None


class TestTraceIdMiddlewareExtraction:
    async def test_uses_existing_header(self) -> None:
        app = TraceCapturingApp()
        mw = TraceIdMiddleware(app, header="x-request-id")
        await AsgiRecorder().call(mw, http_scope(headers=[(b"x-request-id", b"existing-tid")]))

        assert app.seen_trace_id == "existing-tid"

    async def test_generates_id_when_header_missing(self) -> None:
        app = TraceCapturingApp()
        mw = TraceIdMiddleware(app)
        await AsgiRecorder().call(mw, http_scope())

        assert app.seen_trace_id is not None
        assert len(app.seen_trace_id) == 32

    async def test_custom_header_name(self) -> None:
        app = TraceCapturingApp()
        mw = TraceIdMiddleware(app, header="x-correlation-id")
        await AsgiRecorder().call(mw, http_scope(headers=[(b"x-correlation-id", b"corr-001")]))

        assert app.seen_trace_id == "corr-001"


class TestTraceIdMiddlewareResponseHeader:
    async def test_injects_trace_id_in_response(self) -> None:
        app = TraceCapturingApp()
        mw = TraceIdMiddleware(app, header="x-request-id")
        recorder = AsgiRecorder()
        await recorder.call(mw, http_scope(headers=[(b"x-request-id", b"resp-tid")]))

        assert dict(recorder.start_headers).get(b"x-request-id") == b"resp-tid"

    async def test_generated_id_also_in_response(self) -> None:
        app = TraceCapturingApp()
        mw = TraceIdMiddleware(app)
        recorder = AsgiRecorder()
        await recorder.call(mw, http_scope())

        header_dict = dict(recorder.start_headers)
        assert b"x-request-id" in header_dict
        assert len(header_dict[b"x-request-id"]) == 32


class TestTraceIdMiddlewareLogs:
    async def test_a_record_emitted_during_the_request_carries_its_trace_id(
        self, rendering: CapturingHandler
    ) -> None:
        scope = http_scope(headers=[(b"x-request-id", b"log-tid")])

        await AsgiRecorder().call(TraceIdMiddleware(TraceCapturingApp()), scope)

        [(_, fields)] = rendering.rendered
        assert fields["trace_id"] == "log-tid"


class TestTraceIdMiddlewareContextReset:
    async def test_trace_id_cleared_after_request(self) -> None:
        app = TraceCapturingApp()
        mw = TraceIdMiddleware(app)
        await AsgiRecorder().call(mw, http_scope())

        assert get_trace_id() is None

    async def test_trace_id_cleared_even_on_exception(self) -> None:
        async def failing_app(scope: Any, receive: Any, send: Any) -> None:
            raise RuntimeError("boom")

        mw = TraceIdMiddleware(failing_app)
        with pytest.raises(RuntimeError, match="boom"):
            await AsgiRecorder().call(mw, http_scope())

        assert get_trace_id() is None
