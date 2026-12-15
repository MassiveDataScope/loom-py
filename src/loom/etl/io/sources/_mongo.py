"""MongoDB source reader — orchestrator."""

from __future__ import annotations

import logging
import time
from collections.abc import Iterator
from itertools import islice
from typing import Any

import polars as pl

from loom.core.errors import InvalidUse
from loom.core.log_names import LogField
from loom.core.observability.span import elapsed_ms
from loom.etl.declarative.source._from_mongo import FromMongo, SourceRef
from loom.etl.declarative.source._specs import ExtraFieldsMode, MongoSourceSpec
from loom.etl.engines.polars._dtype import frame_type_to_polars
from loom.etl.event import EtlEvent, EtlKey
from loom.etl.io.sources._mongo_batch import (
    BatchProcessorProtocol,
    MongoBatchProcessor,
    align_to_schema,
    apply_declared_schema,
)
from loom.etl.io.sources._mongo_bson import normalize_bson_doc
from loom.etl.io.sources._mongo_predicate import predicate_to_mongo
from loom.etl.io.sources._scan_request import ScanRequest
from loom.etl.io.sources._serialization import _serialization_stats
from loom.etl.schema._schema import LoomDtype

_log = logging.getLogger(__name__)


class MongoSourceReader:
    """Read a :class:`~loom.etl.declarative.source.MongoSourceSpec` into a Polars LazyFrame.

    MongoDB I/O is deferred until ``.collect()`` is called. With ``schema``
    declared, zero queries are issued during ``read()`` — the cursor opens lazily
    inside the scan plugin. Without ``schema``, up to ``min(batch_size, 1024)``
    documents are sampled eagerly to infer the registered schema; the full scan
    opens a fresh cursor on each ``.collect()``.

    Args:
        client:   pymongo ``MongoClient`` (or compatible).
        database: MongoDB database name.
    """

    def __init__(
        self,
        client: Any = None,
        database: str = "",
    ) -> None:
        self._client = client
        self._database = database

    def read(self, spec: Any, params_instance: Any, /) -> pl.LazyFrame:
        from polars.io.plugins import register_io_source

        if self._client is None:
            raise InvalidUse(
                "MongoSourceReader: no client configured. "
                "Pass a pymongo MongoClient and database name at construction time."
            )

        collection = self._client[self._database][spec.collection]
        filter_dict = predicate_to_mongo(spec.filter, params_instance) if spec.filter else {}
        projection = dict.fromkeys(spec.projection, 1) if spec.projection else None

        declared_schema, schema_str_fields = self._resolve_declared_schema(spec)
        batch_processor: BatchProcessorProtocol = MongoBatchProcessor(
            schema_str_fields=schema_str_fields,
            declared_schema=declared_schema or None,
            table=spec.collection,
        )

        registered_schema = self._prepare_scan(
            spec,
            collection,
            filter_dict,
            projection,
            declared_schema,
            batch_processor,
        )

        def _io_source(
            with_columns: list[str] | None,
            predicate: pl.Expr | None,
            n_rows: int | None,
            batch_size_hint: int | None,
        ) -> Any:
            yield from self._scan(
                collection,
                filter_dict,
                projection,
                spec,
                batch_processor,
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

    def _resolve_declared_schema(self, spec: Any) -> tuple[dict[str, pl.DataType], frozenset[str]]:
        if not spec.schema:
            return {}, frozenset()
        field_dtypes = {col.name: frame_type_to_polars(col.dtype) for col in spec.schema}
        str_field_names = frozenset(col.name for col in spec.schema if col.dtype == LoomDtype.UTF8)
        return (field_dtypes, str_field_names)

    def _prepare_scan(
        self,
        spec: Any,
        collection: Any,
        filter_dict: dict[str, Any],
        projection: dict[str, Any] | None,
        declared_schema: dict[str, pl.DataType],
        batch_processor: BatchProcessorProtocol,
    ) -> dict[str, pl.DataType]:
        if declared_schema:
            schema = dict(declared_schema)
            if spec.extra_fields_mode == ExtraFieldsMode.CAPTURE:
                schema["_extra"] = pl.String()
            return schema
        return self._infer_schema_from_first_batch(
            collection, filter_dict, projection, spec, batch_processor
        )

    def _infer_schema_from_first_batch(
        self,
        collection: Any,
        filter_dict: dict[str, Any],
        projection: dict[str, Any] | None,
        spec: Any,
        batch_processor: BatchProcessorProtocol,
    ) -> dict[str, pl.DataType]:
        cursor = self._open_cursor(collection, filter_dict, projection, spec.batch_size, spec.limit)
        inference_size = min(spec.batch_size, 1024)
        docs: list[dict[str, Any]] = []
        try:
            for doc in cursor:
                docs.append(normalize_bson_doc(doc, extended_json=spec.normalize_extended_json))
                if len(docs) >= inference_size:
                    break
        finally:
            cursor.close()
        if not docs:
            _log.info(
                EtlEvent.SOURCE_SCHEMA_INFERRED,
                extra={EtlKey.TABLE: collection.name, EtlKey.ROWS: 0},
            )
            return {}
        frame = batch_processor.build_frame(docs)
        schema = _normalize_null_dtypes(dict(zip(frame.columns, frame.dtypes, strict=True)))
        _log.info(
            EtlEvent.SOURCE_SCHEMA_INFERRED,
            extra={EtlKey.TABLE: collection.name, EtlKey.ROWS: len(docs)},
        )
        return schema  # noqa: RET504

    def _open_cursor(
        self,
        collection: Any,
        filter_dict: dict[str, Any],
        projection: dict[str, Any] | None,
        batch_size: int,
        budget: int | None,
    ) -> Any:
        cursor = collection.find(filter_dict, projection, batch_size=batch_size)
        if budget is not None:
            cursor = cursor.limit(budget)
        _log.info(
            EtlEvent.SOURCE_QUERY_STARTED,
            extra={
                EtlKey.TABLE: collection.name,
                EtlKey.COLUMNS: list(projection) if projection else None,
            },
        )
        return cursor

    def _scan(
        self,
        collection: Any,
        filter_dict: dict[str, Any],
        projection: dict[str, Any] | None,
        spec: MongoSourceSpec,
        batch_processor: BatchProcessorProtocol,
        declared_schema: dict[str, pl.DataType],
        registered_schema: dict[str, pl.DataType],
        request: ScanRequest,
    ) -> Iterator[pl.DataFrame]:
        schema_overrides = declared_schema or registered_schema or None
        remaining = request.row_budget(spec.limit)
        cursor = self._open_cursor(collection, filter_dict, projection, spec.batch_size, remaining)
        batches_yielded = 0
        total_rows = 0
        started = time.perf_counter()
        serialization_failures_mark = _serialization_stats.failures
        try:
            documents = iter(cursor)
            while remaining is None or remaining > 0:
                batch_size = (
                    spec.batch_size if remaining is None else min(spec.batch_size, remaining)
                )
                batch = [
                    normalize_bson_doc(doc, extended_json=spec.normalize_extended_json)
                    for doc in islice(documents, batch_size)
                ]
                if not batch:
                    return
                rows = len(batch)
                frame = batch_processor.build_frame(batch, schema_overrides=schema_overrides)
                if declared_schema:
                    frame = apply_declared_schema(
                        frame, declared_schema, spec.extra_fields_mode, spec.collection
                    )
                else:
                    frame = align_to_schema(frame, registered_schema, table=spec.collection)
                if remaining is not None:
                    remaining -= rows
                total_rows += rows
                batches_yielded += 1
                _log.log(
                    logging.INFO if batches_yielded == 1 else logging.DEBUG,
                    EtlEvent.SOURCE_BATCH_READ,
                    extra={
                        EtlKey.TABLE: collection.name,
                        EtlKey.BATCHES: batches_yielded,
                        EtlKey.ROWS: rows,
                        LogField.DURATION_MS: elapsed_ms(started),
                    },
                )
                yield request.shape(frame)
        finally:
            cursor.close()
            serialization_failures = _serialization_stats.failures - serialization_failures_mark
            if serialization_failures:
                _log.warning(
                    EtlEvent.SOURCE_READ_DEGRADED,
                    extra={
                        EtlKey.TABLE: collection.name,
                        EtlKey.SERIALIZATION_FAILURES: serialization_failures,
                    },
                )
            _log.info(
                EtlEvent.SOURCE_READ_COMPLETED,
                extra={
                    EtlKey.TABLE: collection.name,
                    EtlKey.ROWS: total_rows,
                    EtlKey.BATCHES: batches_yielded,
                    EtlKey.SERIALIZATION_FAILURES: serialization_failures,
                    LogField.DURATION_MS: elapsed_ms(started),
                },
            )


def _normalize_null_dtypes(schema: dict[str, pl.DataType]) -> dict[str, pl.DataType]:
    """Promote Null → String and List(Null) → List(String) in schemaless inference."""
    result: dict[str, pl.DataType] = {}
    for name, dtype in schema.items():
        if dtype == pl.Null:
            result[name] = pl.String()
        elif dtype == pl.List(pl.Null):
            result[name] = pl.List(pl.String())
        else:
            result[name] = dtype
    return result


__all__ = ["FromMongo", "MongoSourceReader", "MongoSourceSpec", "SourceRef"]
