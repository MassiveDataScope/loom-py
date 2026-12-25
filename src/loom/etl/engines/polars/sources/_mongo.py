"""MongoDB source reader — orchestrator."""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass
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


class DocumentNaming:
    """Key the documents of one read by the names of its columns; this one leaves them as stored."""

    def keyed(self, document: dict[str, Any]) -> dict[str, Any]:
        """Return *document* keyed by column name."""
        return document

    def finish(self) -> None:
        """Judge the read once every document of it has been keyed."""


@dataclass(frozen=True, slots=True)
class DocumentScan:
    """One collection as a source asks for it.

    Args:
        collection: Name of the collection.
        filter: Filter document MongoDB applies.
        projection: Fields MongoDB returns; ``None`` returns every field.
        columns: Columns of a schemaless read, in selection order.
        normalize_extended_json: Flatten literal Extended JSON wrappers stored as data.
        batch_size: Documents per batch.
        limit: Hard limit on the documents read.
        schema: Declared schema; ``None`` infers one from the first documents.
        naming: Factory of the naming of one read.
    """

    collection: str
    filter: dict[str, Any]
    projection: dict[str, Any] | None
    columns: tuple[str, ...]
    normalize_extended_json: bool = False
    batch_size: int = 2_000
    limit: int | None = None
    schema: DocumentReadSchema | None = None
    naming: Callable[[], DocumentNaming] = DocumentNaming

    @staticmethod
    def projection_of(fields: Iterable[str]) -> dict[str, int] | None:
        """Return *fields* and no other, ``_id`` only when named; ``None`` returns every field."""
        projection = dict.fromkeys(fields, 1)
        if not projection:
            return None
        projection.setdefault("_id", 0)
        return projection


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
        filter_dict = (
            MongoPredicateDialect(params_instance).render(spec.filter) if spec.filter else {}
        )
        return self.scan(
            DocumentScan(
                collection=spec.collection,
                filter=filter_dict,
                projection=DocumentScan.projection_of(spec.columns),
                columns=spec.columns,
                normalize_extended_json=spec.normalize_extended_json,
                batch_size=spec.batch_size,
                limit=spec.limit,
                schema=DocumentReadSchema.from_spec(spec, table=spec.collection),
            )
        )

    def scan(self, request: DocumentScan) -> pl.LazyFrame:
        """Return the lazy frame of the documents *request* asks for."""
        from polars.io.plugins import register_io_source

        collection = self._access.database()[request.collection]
        batch_processor = partial(
            MongoBatchProcessor,
            declared_schema=request.schema,
            table=request.collection,
            field_drift=_FieldDrift(),
        )
        read_schema = request.schema or self._infer_schema_from_first_batch(
            collection, request, batch_processor()
        )

        def _io_source(
            with_columns: list[str] | None,
            predicate: pl.Expr | None,
            n_rows: int | None,
            batch_size_hint: int | None,
        ) -> Any:
            yield from self._scan(
                collection,
                request,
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

    def _infer_schema_from_first_batch(
        self,
        collection: Any,
        request: DocumentScan,
        batch_processor: MongoBatchProcessor,
    ) -> InferredReadSchema:
        cursor = self._open_cursor(collection, request, request.limit)
        inference_size = min(request.batch_size, 1024)
        naming = request.naming()
        docs: list[dict[str, Any]] = []
        try:
            for doc in cursor:
                docs.append(
                    normalize_bson_doc(
                        naming.keyed(doc), extended_json=request.normalize_extended_json
                    )
                )
                if len(docs) >= inference_size:
                    break
        finally:
            cursor.close()
        read_schema = InferredReadSchema.from_sample(
            batch_processor.build_frame(docs), request.columns, table=request.collection
        )
        _log.info(
            ETLEvent.SOURCE_SCHEMA_INFERRED,
            extra={ETLKey.TABLE: collection.name, ETLKey.ROWS: len(docs)},
        )
        return read_schema  # noqa: RET504

    def _open_cursor(self, collection: Any, request: DocumentScan, budget: int | None) -> Any:
        projection = request.projection
        cursor = collection.find(request.filter, projection, batch_size=request.batch_size)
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
        request: DocumentScan,
        batch_processor: MongoBatchProcessor,
        read_schema: DocumentReadSchema | InferredReadSchema,
        asked: ScanRequest,
    ) -> Iterator[pl.DataFrame]:
        budget = asked.row_budget(request.limit)
        cursor = None if budget == 0 else self._open_cursor(collection, request, budget)
        naming = request.naming()
        batches_yielded = 0
        total_rows = 0
        started = time.perf_counter()
        serialization_failures_mark = _serialization_stats.failures
        try:
            documents = iter(() if cursor is None else cursor)
            registered = read_schema.registered
            while True:
                batch = [
                    normalize_bson_doc(
                        naming.keyed(doc), extended_json=request.normalize_extended_json
                    )
                    for doc in islice(documents, request.batch_size)
                ]
                if not batch:
                    break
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
                yield asked.shape(frame)
            if budget is None or total_rows < budget:
                naming.finish()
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


__all__ = [
    "DocumentNaming",
    "DocumentScan",
    "FromMongo",
    "MongoSourceReader",
    "MongoSourceSpec",
]
