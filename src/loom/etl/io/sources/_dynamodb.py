"""DynamoDB source reader — orchestrator."""

from __future__ import annotations

import contextlib
import logging
import queue
import threading
import time
from collections.abc import Generator, Iterator, Sequence
from concurrent.futures import Future, ThreadPoolExecutor
from typing import Any

import polars as pl

from loom.core.errors import InvalidUse
from loom.core.log_names import LogField
from loom.core.observability.span import elapsed_ms
from loom.etl.declarative.source._from_dynamodb import FromDynamoDB
from loom.etl.declarative.source._specs import DynamoDBSourceSpec, ExtraFieldsMode
from loom.etl.engines.polars._dtype import frame_type_to_polars
from loom.etl.event import EtlEvent, EtlKey
from loom.etl.io.sources._dynamodb_items import normalize_dynamo_item
from loom.etl.io.sources._dynamodb_predicate import DynamoFilterExpression
from loom.etl.io.sources._mongo_batch import (
    BatchProcessorProtocol,
    MongoBatchProcessor,
    align_to_schema,
    apply_declared_schema,
    normalize_null_dtypes,
)
from loom.etl.io.sources._scan_request import ScanRequest
from loom.etl.io.sources._serialization import _serialization_stats
from loom.etl.schema._schema import LoomDtype

_log = logging.getLogger(__name__)

_QUEUE_POLL_S = 0.1


class DynamoDBSourceReader:
    """Read a :class:`~loom.etl.declarative.source.DynamoDBSourceSpec` into a Polars LazyFrame.

    DynamoDB I/O is deferred until ``.collect()`` is called. With ``schema``
    declared, zero requests are issued during ``read()`` — the scan starts
    lazily inside the scan plugin. Without ``schema``, up to
    ``min(batch_size, 1024)`` items are sampled eagerly to infer the
    registered schema; the full scan restarts on each ``.collect()``.

    Filter and projection are pushed down server-side (``FilterExpression`` /
    ``ProjectionExpression``); ``spec.total_segments`` enables a parallel
    segmented scan with one worker thread per segment.

    Args:
        client: boto3 low-level ``dynamodb`` client (or compatible).
    """

    def __init__(self, client: Any = None) -> None:
        self._client = client

    def read(self, spec: Any, params_instance: Any, /) -> pl.LazyFrame:
        from polars.io.plugins import register_io_source

        if self._client is None:
            raise InvalidUse(
                "DynamoDBSourceReader: no client configured. "
                "Pass a boto3 dynamodb client at construction time."
            )

        scan_kwargs = self._build_scan_kwargs(spec, params_instance)
        declared_schema, schema_str_fields = self._resolve_declared_schema(spec)

        def batch_processor() -> MongoBatchProcessor:
            return MongoBatchProcessor(
                schema_str_fields=schema_str_fields,
                declared_schema=declared_schema or None,
                table=spec.table,
            )

        registered_schema = self._prepare_scan(
            spec, scan_kwargs, declared_schema, batch_processor()
        )

        def _io_source(
            with_columns: list[str] | None,
            predicate: pl.Expr | None,
            n_rows: int | None,
            batch_size_hint: int | None,
        ) -> Any:
            yield from self._scan(
                scan_kwargs,
                spec,
                batch_processor(),
                declared_schema,
                registered_schema,
                ScanRequest(with_columns, predicate, n_rows),
            )

        return register_io_source(
            _io_source,
            schema=registered_schema,
            validate_schema=False,
            is_pure=False,
        )

    def _resolve_declared_schema(
        self, spec: DynamoDBSourceSpec
    ) -> tuple[dict[str, pl.DataType], frozenset[str]]:
        if not spec.schema:
            return {}, frozenset()
        field_dtypes = {col.name: frame_type_to_polars(col.dtype) for col in spec.schema}
        str_field_names = frozenset(col.name for col in spec.schema if col.dtype == LoomDtype.UTF8)
        return (field_dtypes, str_field_names)

    def _prepare_scan(
        self,
        spec: DynamoDBSourceSpec,
        scan_kwargs: dict[str, Any],
        declared_schema: dict[str, pl.DataType],
        batch_processor: BatchProcessorProtocol,
    ) -> dict[str, pl.DataType]:
        if declared_schema:
            schema = dict(declared_schema)
            if spec.extra_fields_mode == ExtraFieldsMode.CAPTURE:
                schema["_extra"] = pl.String()
            return schema
        return self._infer_schema_from_sample(scan_kwargs, spec, batch_processor)

    def _build_scan_kwargs(self, spec: DynamoDBSourceSpec, params_instance: Any) -> dict[str, Any]:
        """Compile the spec into the base ``client.scan()`` keyword arguments."""
        kwargs: dict[str, Any] = {"TableName": spec.table, "Limit": spec.batch_size}
        if spec.consistent_read:
            kwargs["ConsistentRead"] = True
        names: dict[str, str] = {}
        values: dict[str, dict[str, Any]] = {}
        if spec.filter is not None:
            compiled = DynamoFilterExpression.from_predicate(spec.filter, params_instance)
            kwargs["FilterExpression"] = compiled.expression
            names.update(compiled.attribute_names)
            values.update(compiled.attribute_values)
        if spec.projection:
            aliases = {f"#p{i}": name for i, name in enumerate(spec.projection)}
            kwargs["ProjectionExpression"] = ", ".join(aliases)
            names.update(aliases)
        if names:
            kwargs["ExpressionAttributeNames"] = names
        if values:
            kwargs["ExpressionAttributeValues"] = values
        return kwargs

    def _sequential_items(
        self, scan_kwargs: dict[str, Any], limit: int | None = None
    ) -> Generator[dict[str, Any], None, None]:
        """Page the table sequentially, yielding each item normalized exactly once.

        When *limit* is set, the per-request ``Limit`` is capped at the remaining
        item budget and paging stops as soon as the budget is exhausted — no items
        beyond the limit are fetched or normalized.
        """
        kwargs = dict(scan_kwargs)
        remaining = limit
        while True:
            if remaining is not None:
                if remaining <= 0:
                    return
                kwargs["Limit"] = min(kwargs["Limit"], remaining)
            response = self._client.scan(**kwargs)
            items = response.get("Items", ())
            for item in items:
                yield normalize_dynamo_item(item)
            if remaining is not None:
                remaining -= len(items)
            last_key = response.get("LastEvaluatedKey")
            if not last_key:
                return
            kwargs["ExclusiveStartKey"] = last_key

    def _open_item_source(
        self,
        scan_kwargs: dict[str, Any],
        spec: DynamoDBSourceSpec,
        effective_limit: int | None,
    ) -> Generator[dict[str, Any], None, None] | _ParallelSegmentScanner:
        _log.info(EtlEvent.SOURCE_QUERY_STARTED, extra={EtlKey.TABLE: spec.table})
        if spec.total_segments is not None:
            return _ParallelSegmentScanner(
                self._client, scan_kwargs, spec.total_segments, effective_limit
            )
        return self._sequential_items(scan_kwargs, effective_limit)

    def _infer_schema_from_sample(
        self,
        scan_kwargs: dict[str, Any],
        spec: DynamoDBSourceSpec,
        batch_processor: BatchProcessorProtocol,
    ) -> dict[str, pl.DataType]:
        inference_size = min(spec.batch_size, 1024)
        items: list[dict[str, Any]] = []
        sample_kwargs = {**scan_kwargs, "Limit": inference_size}
        source = self._sequential_items(sample_kwargs, inference_size)
        try:
            for item in source:
                items.append(item)
                if len(items) >= inference_size:
                    break
        finally:
            source.close()
        if not items:
            _log.info(
                EtlEvent.SOURCE_SCHEMA_INFERRED, extra={EtlKey.TABLE: spec.table, EtlKey.ROWS: 0}
            )
            return {}
        frame = batch_processor.build_frame(items)
        schema = normalize_null_dtypes(dict(zip(frame.columns, frame.dtypes, strict=True)))
        _log.info(
            EtlEvent.SOURCE_SCHEMA_INFERRED,
            extra={EtlKey.TABLE: spec.table, EtlKey.ROWS: len(items)},
        )
        return schema  # noqa: RET504

    def _frames_from_items(
        self,
        items: Generator[dict[str, Any], None, None] | _ParallelSegmentScanner,
        spec: DynamoDBSourceSpec,
        batch_processor: BatchProcessorProtocol,
        declared_schema: dict[str, pl.DataType],
        registered_schema: dict[str, pl.DataType],
        request: ScanRequest,
        tracker: _ScanTracker,
    ) -> Iterator[pl.DataFrame]:
        schema_overrides = declared_schema or registered_schema or None

        def _emit(batch: list[dict[str, Any]]) -> pl.DataFrame:
            frame = batch_processor.build_frame(batch, schema_overrides=schema_overrides)
            if declared_schema:
                frame = apply_declared_schema(
                    frame, declared_schema, spec.extra_fields_mode, spec.table
                )
            else:
                frame = align_to_schema(frame, registered_schema, table=spec.table)
            tracker.record(len(batch))
            return request.shape(frame)

        batch: list[dict[str, Any]] = []
        for item in items:
            batch.append(item)
            if len(batch) < spec.batch_size:
                continue
            yield _emit(batch)
            batch = []
        if batch:
            yield _emit(batch)

    def _scan(
        self,
        scan_kwargs: dict[str, Any],
        spec: DynamoDBSourceSpec,
        batch_processor: MongoBatchProcessor,
        declared_schema: dict[str, pl.DataType],
        registered_schema: dict[str, pl.DataType],
        request: ScanRequest,
    ) -> Iterator[pl.DataFrame]:
        budget = request.row_budget(spec.limit)
        source = self._open_item_source(scan_kwargs, spec, budget)
        tracker = _ScanTracker(spec.table, batch_processor)
        try:
            yield from self._frames_from_items(
                source,
                spec,
                batch_processor,
                declared_schema,
                registered_schema,
                request,
                tracker,
            )
        finally:
            source.close()
            tracker.log_complete()


class _ParallelSegmentScanner:
    """Parallel segmented Scan — one producer thread per segment.

    Producers page their segment and push normalized-item chunks into a
    bounded queue (``maxsize = total_segments * 2``) to cap memory. The
    consumer (:meth:`__iter__`) drains chunks until every segment posts its
    ``None`` sentinel; each sentinel triggers a fail-fast check so a failed
    segment aborts the whole scan immediately instead of letting the other
    segments finish paging the table. :meth:`close` stops producers between
    pages via a shared event, drains the queue to unblock them, joins the
    pool, and logs any segment error that was never surfaced (a legitimate
    case when the consumer stopped early on a satisfied limit).
    """

    def __init__(
        self,
        client: Any,
        scan_kwargs: dict[str, Any],
        total_segments: int,
        budget: int | None = None,
        *,
        budget_changed: threading.Condition | None = None,
    ) -> None:
        """Start the segment workers.

        Tests inject `budget_changed` before the threads start in this
        constructor. Patching `threading.Condition` would also replace the
        condition inside `threading.Event`.
        """
        self._total = total_segments
        self._remaining = budget
        self._reserved = 0
        self._budget_changed = (
            budget_changed if budget_changed is not None else threading.Condition()
        )
        self._queue: queue.Queue[list[dict[str, Any]] | None] = queue.Queue(
            maxsize=total_segments * 2
        )
        self._stop = threading.Event()
        self._error_raised = False
        self._executor = ThreadPoolExecutor(
            max_workers=total_segments, thread_name_prefix="loom-dynamodb-scan"
        )
        self._futures: list[Future[None]] = []
        try:
            for segment in range(total_segments):
                self._futures.append(
                    self._executor.submit(self._produce, client, scan_kwargs, segment)
                )
        except BaseException:
            self.close()
            raise

    def _produce(self, client: Any, scan_kwargs: dict[str, Any], segment: int) -> None:
        kwargs = dict(scan_kwargs)
        kwargs["Segment"] = segment
        kwargs["TotalSegments"] = self._total
        page_limit = scan_kwargs["Limit"]
        try:
            while not self._stop.is_set():
                reservation = self._reserve_page(page_limit)
                if reservation == 0:
                    return
                kwargs["Limit"] = reservation
                items: Sequence[dict[str, Any]] = ()
                try:
                    response = client.scan(**kwargs)
                    items = response.get("Items", ())
                finally:
                    self._finish_page(reservation, len(items))
                if items:
                    self._put([normalize_dynamo_item(item) for item in items])
                last_key = response.get("LastEvaluatedKey")
                if not last_key:
                    return
                kwargs["ExclusiveStartKey"] = last_key
        finally:
            self._put(None)

    def _reserve_page(self, page_limit: int) -> int:
        """Wait for in-flight pages to settle when all capacity is reserved."""
        if self._remaining is None:
            return page_limit
        with self._budget_changed:
            while self._remaining == self._reserved and self._reserved and not self._stop.is_set():
                self._budget_changed.wait()
            if self._stop.is_set():
                return 0
            reservation = min(page_limit, self._remaining - self._reserved)
            self._reserved += reservation
            return reservation

    def _finish_page(self, reservation: int, rows: int) -> None:
        with self._budget_changed:
            if self._remaining is not None:
                self._remaining -= rows
                self._reserved -= reservation
                self._budget_changed.notify_all()

    def _put(self, chunk: list[dict[str, Any]] | None) -> None:
        """Bounded put that gives up when the consumer has closed the scan."""
        while True:
            if self._stop.is_set() and chunk is not None:
                return
            try:
                self._queue.put(chunk, timeout=_QUEUE_POLL_S)
                return
            except queue.Full:
                if self._stop.is_set():
                    return

    def __iter__(self) -> Iterator[dict[str, Any]]:
        finished = 0
        while finished < self._total:
            chunk = self._queue.get()
            if chunk is None:
                finished += 1
                self._raise_producer_errors()
                continue
            yield from chunk
        self._raise_final_errors()

    def _raise_producer_errors(self) -> None:
        """Fail fast: abort the scan on the first segment that finished with an error."""
        for future in self._futures:
            if not future.done() or future.cancelled():
                continue
            exc = future.exception()
            if exc is not None:
                self._abort(exc)

    def _raise_final_errors(self) -> None:
        """Blocking error check once every sentinel arrived — closes the sentinel/done race."""
        for future in self._futures:
            if future.cancelled():
                continue
            exc = future.exception()
            if exc is not None:
                self._abort(exc)

    def _abort(self, exc: BaseException) -> None:
        self._error_raised = True
        self._stop.set()
        raise exc

    def _log_unraised_errors(self) -> None:
        if self._error_raised:
            return
        for segment, future in enumerate(self._futures):
            if not future.done() or future.cancelled():
                continue
            exc = future.exception()
            if exc is not None:
                _log.warning(
                    EtlEvent.DYNAMODB_SEGMENT_FAILED,
                    extra={EtlKey.SEGMENT: segment},
                    exc_info=exc,
                )

    def close(self) -> None:
        """Stop producers, drain the queue, join the pool, and log unraised segment errors."""
        self._stop.set()
        with self._budget_changed:
            self._budget_changed.notify_all()
        with contextlib.suppress(queue.Empty):
            while True:
                self._queue.get_nowait()
        self._executor.shutdown(wait=True, cancel_futures=True)
        self._log_unraised_errors()


class _ScanTracker:
    """Accumulates per-scan counters and emits structured progress logs."""

    def __init__(self, table: str, batch_processor: MongoBatchProcessor) -> None:
        self._table = table
        self._batch_processor = batch_processor
        self._refused_mark = batch_processor.refused_values
        self._batches = 0
        self._rows = 0
        self._started = time.perf_counter()
        self._failures_mark = _serialization_stats.failures

    def record(self, rows: int) -> None:
        self._rows += rows
        self._batches += 1
        payload: dict[str, object] = {
            EtlKey.TABLE: self._table,
            EtlKey.BATCHES: self._batches,
            EtlKey.ROWS: rows,
            LogField.DURATION_MS: elapsed_ms(self._started),
        }
        if self._batches == 1:
            _log.info(EtlEvent.SOURCE_BATCH_READ, extra=payload)
        else:
            _log.debug(EtlEvent.SOURCE_BATCH_READ, extra=payload)

    def log_complete(self) -> None:
        serialization_failures = _serialization_stats.failures - self._failures_mark
        refused_values = self._batch_processor.refused_values - self._refused_mark
        if serialization_failures or refused_values:
            _log.warning(
                EtlEvent.SOURCE_READ_DEGRADED,
                extra={
                    EtlKey.TABLE: self._table,
                    EtlKey.SERIALIZATION_FAILURES: serialization_failures,
                    EtlKey.REFUSED_VALUES: refused_values,
                },
            )
        _log.info(
            EtlEvent.SOURCE_READ_COMPLETED,
            extra={
                EtlKey.TABLE: self._table,
                EtlKey.ROWS: self._rows,
                EtlKey.BATCHES: self._batches,
                EtlKey.SERIALIZATION_FAILURES: serialization_failures,
                EtlKey.REFUSED_VALUES: refused_values,
                LogField.DURATION_MS: elapsed_ms(self._started),
            },
        )


__all__ = ["DynamoDBSourceReader", "DynamoDBSourceSpec", "FromDynamoDB"]
