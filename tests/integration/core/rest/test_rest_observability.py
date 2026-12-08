"""Integration tests — REST observability: trace_id propagation and span events.

Verifies that:
  - ``TraceIdMiddleware`` echoes the incoming ``x-request-id`` back in the
    response header.
  - A missing header causes the middleware to generate a valid trace-id.
  - Error response bodies carry the same ``trace_id`` that was set by the
    middleware (end-to-end correlation).
  - ``Observability.span()`` emits START → END/ERROR events to every
    observer wired into the REST layer.

Infrastructure:
    - FastAPI request stack with ``TraceIdMiddleware``
    - ``HttpTestHarness`` for repository injection
    - ``InMemoryRepository`` (zero-dependency)
    - In-process ``_RecordingObserver`` for span event assertions
"""

from __future__ import annotations

from loom.core.errors import NotFound
from loom.core.observability.event import EventKind, LifecycleEvent, Scope
from tests.integration.core.rest.conftest import ObservedClient


class _RecordingObserver:
    def __init__(self) -> None:
        self.events: list[LifecycleEvent] = []

    def on_event(self, event: LifecycleEvent) -> None:
        self.events.append(event)


class TestTraceIdPropagation:
    def test_client_trace_id_echoed_in_response_header(
        self, observed_client: ObservedClient
    ) -> None:
        client = observed_client()

        resp = client.post(
            "/products/",
            json={"name": "Widget", "price": 10.0},
            headers={"x-request-id": "my-trace-123"},
        )

        assert resp.status_code == 201
        assert resp.headers.get("x-request-id") == "my-trace-123"

    def test_missing_header_generates_trace_id_in_response(
        self, observed_client: ObservedClient
    ) -> None:
        client = observed_client()

        resp = client.post("/products/", json={"name": "Widget", "price": 10.0})

        assert resp.status_code == 201
        trace_id = resp.headers.get("x-request-id")
        assert trace_id is not None
        assert len(trace_id) > 0

    def test_each_request_gets_distinct_trace_id(self, observed_client: ObservedClient) -> None:
        client = observed_client()

        resp1 = client.post("/products/", json={"name": "A", "price": 1.0})
        resp2 = client.post("/products/", json={"name": "B", "price": 2.0})

        assert resp1.headers.get("x-request-id") != resp2.headers.get("x-request-id")


# ---------------------------------------------------------------------------
# Trace-id in error response body
# ---------------------------------------------------------------------------


class TestTraceIdInErrorBody:
    def test_error_body_carries_propagated_trace_id(self, observed_client: ObservedClient) -> None:
        client = observed_client(read_error=NotFound("Product", id=1))

        resp = client.get(
            "/products/1",
            headers={"x-request-id": "error-trace-xyz"},
        )

        assert resp.status_code == 404
        detail = resp.json()["detail"]
        assert detail["trace_id"] == "error-trace-xyz"

    def test_error_body_has_non_null_trace_id_without_header(
        self, observed_client: ObservedClient
    ) -> None:
        client = observed_client(read_error=NotFound("Product", id=99))

        resp = client.get("/products/99")

        assert resp.status_code == 404
        detail = resp.json()["detail"]
        assert detail["trace_id"] is not None


# ---------------------------------------------------------------------------
# Observability span events through REST layer
# ---------------------------------------------------------------------------


class TestSpanEventsFromRESTLayer:
    def test_successful_request_emits_start_then_end(self, observed_client: ObservedClient) -> None:
        observer = _RecordingObserver()
        client = observed_client(observer=observer)

        resp = client.post("/products/", json={"name": "Widget", "price": 10.0})

        assert resp.status_code == 201
        kinds = [e.kind for e in observer.events]
        assert EventKind.START in kinds
        assert EventKind.END in kinds
        assert EventKind.ERROR not in kinds

    def test_failed_request_emits_start_then_error(self, observed_client: ObservedClient) -> None:
        observer = _RecordingObserver()
        client = observed_client(
            read_error=NotFound("Product", id=1),
            observer=observer,
        )

        resp = client.get("/products/1")

        assert resp.status_code == 404
        kinds = [e.kind for e in observer.events]
        assert EventKind.START in kinds
        assert EventKind.ERROR in kinds

    def test_span_scope_is_use_case(self, observed_client: ObservedClient) -> None:
        observer = _RecordingObserver()
        client = observed_client(observer=observer)

        client.post("/products/", json={"name": "Widget", "price": 10.0})

        assert all(e.scope == Scope.USE_CASE for e in observer.events)

    def test_end_event_has_positive_duration_ms(self, observed_client: ObservedClient) -> None:
        observer = _RecordingObserver()
        client = observed_client(observer=observer)

        client.post("/products/", json={"name": "Widget", "price": 10.0})

        end_events = [e for e in observer.events if e.kind == EventKind.END]
        assert end_events, "no END event emitted"
        assert end_events[0].duration_ms is not None
        assert end_events[0].duration_ms >= 0

    def test_span_name_matches_use_case_class(self, observed_client: ObservedClient) -> None:
        observer = _RecordingObserver()
        client = observed_client(observer=observer)

        client.post("/products/", json={"name": "Widget", "price": 10.0})

        assert all(e.name == "CreateProductUseCase" for e in observer.events)

    def test_broken_observer_does_not_break_request(self, observed_client: ObservedClient) -> None:
        class _BrokenObserver:
            def on_event(self, event: LifecycleEvent) -> None:
                raise RuntimeError("observer crash")

        client = observed_client(observer=_BrokenObserver())

        resp = client.post("/products/", json={"name": "Widget", "price": 10.0})

        assert resp.status_code == 201
