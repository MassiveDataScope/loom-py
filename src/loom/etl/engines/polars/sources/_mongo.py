"""MongoDB source reader — orchestrator."""

from __future__ import annotations

import logging
import time
from collections.abc import Iterator
from functools import partial
from itertools import islice
from typing import Any

import polars as pl

from loom.core.connections import MongoConnection
from loom.core.log_names import LogField
from loom.core.observability.span import elapsed_ms
from loom.etl.declarative.source._from_mongo import FromMongo
from loom.etl.declarative.source._specs import MongoSourceSpec
from loom.etl.engines.polars._mongo_connection import MongoAccess
from loom.etl.engines.polars.sources._mongo_batch import (
    DocumentReadSchema,
    InferredReadSchema,
    MongoBatchProcessor,
    _FieldDrift,
)
from loom.etl.engines.polars.sources._mongo_bson import normalize_bson_doc
from loom.etl.engines.polars.sources._mongo_predicate import MongoPredicateDialect
from loom.etl.engines.polars.sources._scan_request import ScanRequest
from loom.etl.engines.polars.sources._serialization import _serialization_stats
from loom.etl.event import ETLEvent, ETLKey

_log = logging.getLogger(__name__)


class MongoSourceReader:
    """Read a :class:`~loom.etl.declarative.source.MongoSourceSpec` into a Polars LazyFrame.

    MongoDB I/O is deferred until ``.collect()`` is called. With ``schema``
    declared, zero queries are issued during ``read()`` — the cursor opens lazily
    inside the scan plugin. Without ``schema``, up to ``min(batch_size, 1024)``
    documents are sampled eagerly to infer the registered schema; the full scan
    opens a fresh cursor on each ``.collect()``.

    Args:
        client:     pymongo ``MongoClient`` (or compatible).  Takes precedence over
                    *connection*.
        database:   Database read through *client*.
        connection: The ``storage.mongo`` connection; its client opens on the first read.
    """

    def __init__(
        self,
        client: Any = None,
        database: str = "",
        *,
        connection: MongoConnection | None = None,
    ) -> None:
        self._access = MongoAccess(connection, client, database, owner="MongoSourceReader")

    def read(self, spec: Any, params_instance: Any, /) -> pl.LazyFrame:
        from polars.io.plugins import register_io_source

        collection = self._access.database()[spec.collection]
        filter_dict = (
            MongoPredicateDialect(params_instance).render(spec.filter) if spec.filter else {}
        )
        projection = dict.fromkeys(spec.columns, 1) if spec.columns else None
        if projection is not None:
            projection.setdefault("_id", 0)

        declared_schema = DocumentReadSchema.from_spec(spec, table=spec.collection)

        batch_processor = partial(
            MongoBatchProcessor,
            declared_schema=declared_schema,
            table=spec.collection,
            field_drift=_FieldDrift(),
        )

        read_schema = self._prepare_scan(
            spec,
            collection,
            filter_dict,
            projection,
            declared_schema,
            batch_processor(),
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
                batch_processor(),
                read_schema,
                ScanRequest(with_columns, predicate, n_rows),
            )

        return register_io_source(
            _io_source,
            schema=read_schema.registered,
            validate_schema=False,
            is_pure=False,
        )

    def _prepare_scan(
        self,
        spec: Any,
        collection: Any,
        filter_dict: dict[str, Any],
        projection: dict[str, Any] | None,
        declared_schema: DocumentReadSchema | None,
        batch_processor: MongoBatchProcessor,
    ) -> DocumentReadSchema | InferredReadSchema:
        if declared_schema is not None:
            return declared_schema
        return self._infer_schema_from_first_batch(
            collection, filter_dict, projection, spec, batch_processor
        )

    def _infer_schema_from_first_batch(
        self,
        collection: Any,
        filter_dict: dict[str, Any],
        projection: dict[str, Any] | None,
        spec: Any,
        batch_processor: MongoBatchProcessor,
    ) -> InferredReadSchema:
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
        read_schema = InferredReadSchema.from_sample(
            batch_processor.build_frame(docs), spec.columns, table=spec.collection
        )
        _log.info(
            ETLEvent.SOURCE_SCHEMA_INFERRED,
            extra={ETLKey.TABLE: collection.name, ETLKey.ROWS: len(docs)},
        )
        return read_schema  # noqa: RET504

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
            ETLEvent.SOURCE_QUERY_STARTED,
            extra={
                ETLKey.TABLE: collection.name,
                ETLKey.COLUMNS: [name for name, include in projection.items() if include]
                if projection
                else None,
            },
        )
        return cursor

    def _scan(
        self,
        collection: Any,
        filter_dict: dict[str, Any],
        projection: dict[str, Any] | None,
        spec: MongoSourceSpec,
        batch_processor: MongoBatchProcessor,
        read_schema: DocumentReadSchema | InferredReadSchema,
        request: ScanRequest,
    ) -> Iterator[pl.DataFrame]:
        budget = request.row_budget(spec.limit)
        cursor = (
            None
            if budget == 0
            else self._open_cursor(collection, filter_dict, projection, spec.batch_size, budget)
        )
        batches_yielded = 0
        total_rows = 0
        started = time.perf_counter()
        serialization_failures_mark = _serialization_stats.failures
        try:
            documents = iter(() if cursor is None else cursor)
            registered = read_schema.registered
            while True:
                batch = [
                    normalize_bson_doc(doc, extended_json=spec.normalize_extended_json)
                    for doc in islice(documents, spec.batch_size)
                ]
                if not batch:
                    return
                rows = len(batch)
                frame = read_schema.apply(
                    batch_processor.build_frame(batch, fallback_schema=registered)
                )
                total_rows += rows
                batches_yielded += 1
                _log.log(
                    logging.INFO if batches_yielded == 1 else logging.DEBUG,
                    ETLEvent.SOURCE_BATCH_READ,
                    extra={
                        ETLKey.TABLE: collection.name,
                        ETLKey.BATCHES: batches_yielded,
                        ETLKey.ROWS: rows,
                        LogField.DURATION_MS: elapsed_ms(started),
                    },
                )
                yield request.shape(frame)
        finally:
            if cursor is not None:
                cursor.close()
            serialization_failures = _serialization_stats.failures - serialization_failures_mark
            refused_values = batch_processor.refused_values
            if serialization_failures or refused_values:
                _log.warning(
                    ETLEvent.SOURCE_READ_DEGRADED,
                    extra={
                        ETLKey.TABLE: collection.name,
                        ETLKey.SERIALIZATION_FAILURES: serialization_failures,
                        ETLKey.REFUSED_VALUES: refused_values,
                    },
                )
            _log.info(
                ETLEvent.SOURCE_READ_COMPLETED,
                extra={
                    ETLKey.TABLE: collection.name,
                    ETLKey.ROWS: total_rows,
                    ETLKey.BATCHES: batches_yielded,
                    ETLKey.SERIALIZATION_FAILURES: serialization_failures,
                    ETLKey.REFUSED_VALUES: refused_values,
                    LogField.DURATION_MS: elapsed_ms(started),
                },
            )


__all__ = ["FromMongo", "MongoSourceReader", "MongoSourceSpec"]
