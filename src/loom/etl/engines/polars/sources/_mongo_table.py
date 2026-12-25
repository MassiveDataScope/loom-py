"""Read with ``FromTable`` the collections of a routed MongoDB store."""

from __future__ import annotations

import logging
from collections.abc import Mapping
from functools import partial
from itertools import chain
from typing import Any

import polars as pl

from loom.core.errors import InvalidType, InvalidUse, InvalidValue
from loom.etl.declarative.expr._predicate_dialect import PredicateRefs
from loom.etl.declarative.source import SourceSpec, TableSourceSpec
from loom.etl.engines.polars._declared_read import PolarsDeclaredRead
from loom.etl.engines.polars.dtype import frame_type_to_polars
from loom.etl.engines.polars.sources._mongo import DocumentNaming, DocumentScan, MongoSourceReader
from loom.etl.engines.polars.sources._mongo_batch import DocumentReadSchema
from loom.etl.engines.polars.sources._mongo_predicate import MongoTablePredicateDialect
from loom.etl.event import ETLEvent, ETLKey, SchemaDrift
from loom.etl.ports import SourceReader
from loom.stores.mongo.collection import MongoCollection

_ID = "_id"

_log = logging.getLogger(__name__)


class _ModelNaming(DocumentNaming):
    """Take the first non-null value of the stored names of each field.

    Args:
        names: Stored names of each field read.
        collection: Collection named by the warning and the error.
    """

    def __init__(self, names: Mapping[str, tuple[str, ...]], collection: str) -> None:
        self._names = names
        self._collection = collection
        self._unseen = {name for name, stored in names.items() if stored != (_ID,)}
        self._requested = len(self._unseen)
        self._documents = 0

    def keyed(self, document: dict[str, Any]) -> dict[str, Any]:
        self._documents += 1
        self._unseen -= {
            name for name in self._unseen if any(s in document for s in self._names[name])
        }
        return {
            name: next((document[s] for s in stored if document.get(s) is not None), None)
            for name, stored in self._names.items()
        }

    def finish(self) -> None:
        """Report the fields no document holds.

        Raises:
            InvalidValue: When there are documents and they hold none of the requested fields.
        """
        if not self._documents or not self._unseen:
            return
        absent = sorted(self._unseen)
        if len(absent) == self._requested:
            raise InvalidValue(
                f"{self._collection}: no document holds any of the fields {', '.join(absent)}"
            )
        _log.warning(
            ETLEvent.SOURCE_SCHEMA_DRIFTED,
            extra={
                ETLKey.TABLE: self._collection,
                ETLKey.COLUMNS: absent,
                ETLKey.DRIFT: SchemaDrift.FIELDS_ABSENT,
            },
        )


class MongoTableReader(SourceReader):
    """Read the tables of one MongoDB store, naming the columns as the model does.

    MongoDB narrows the documents and Polars applies the predicates again, so a
    filter keeps the rows it keeps on a Delta table.

    Args:
        documents: Reader of the store's collections.
        collections: Collection of a model by class name; a table without one is
            read from the collection of its own name.
    """

    def __init__(self, documents: MongoSourceReader, collections: Mapping[str, str]) -> None:
        self._documents = documents
        self._collections = collections

    def read(self, spec: SourceSpec, params_instance: Any, /) -> pl.LazyFrame:
        """Read the collection of *spec*.

        Args:
            spec: Compiled table source specification.
            params_instance: Concrete params for current run.

        Returns:
            Lazy frame over the documents read.

        Raises:
            InvalidType: When *spec* is not a table source.
            InvalidUse: When a predicate names a nested field.
            InvalidValue: When a declared read names a column its schema lacks.
        """
        if not isinstance(spec, TableSourceSpec):
            raise InvalidType(f"MongoTableReader does not support source kind {spec.kind!r}.")
        table = spec.table_ref.ref
        filtered = PredicateRefs(spec.predicates).columns
        if nested := [name for name in filtered if "." in name]:
            raise InvalidUse(
                f"Table {table!r}: where() names the nested field {nested[0]!r}, which is "
                "not filtered in Mongo; filter it in the step"
            )
        if not spec.full_schema:
            return self._read_as_stored(spec, params_instance)
        return self._read_declared(spec, params_instance, filtered)

    def _collection_of(self, spec: TableSourceSpec) -> str:
        table = spec.table_ref.ref
        if spec.model is None:
            return table
        return self._collections.get(spec.model.__name__, table)

    def _read_as_stored(self, spec: TableSourceSpec, params_instance: Any) -> pl.LazyFrame:
        dialect = MongoTablePredicateDialect(params_instance, names={}, dtypes={})
        frame = self._documents.scan(
            DocumentScan(
                collection=self._collection_of(spec),
                filter=dialect.where(spec.predicates),
                projection=DocumentScan.projection_of(spec.columns),
                columns=spec.columns,
            )
        )
        return PolarsDeclaredRead(json_columns=spec.json_columns).apply(frame)

    def _read_declared(
        self, spec: TableSourceSpec, params_instance: Any, filtered: tuple[str, ...]
    ) -> pl.LazyFrame:
        collection = self._collection_of(spec)
        declared = {column.name: column for column in spec.full_schema}
        requested = dict.fromkeys(
            (
                *(spec.columns or declared),
                *filtered,
                *(column.column for column in spec.json_columns),
            )
        )
        if unknown := [name for name in requested if name not in declared]:
            raise InvalidValue(
                f"Table {spec.table_ref.ref!r}: {', '.join(unknown)} not in the declared schema"
            )
        columns = tuple(declared[name] for name in requested)
        layout = MongoCollection()
        names = {name: (name,) for name in requested}
        if spec.model is not None:
            layout = MongoCollection.declared_by(spec.model)
            stored_names = layout.stored_names(spec.model)
            names = {name: stored_names[name] for name in requested}
        dialect = MongoTablePredicateDialect(
            params_instance,
            names=names,
            dtypes={column.name: frame_type_to_polars(column.dtype) for column in columns},
        )
        pushed = dialect.where(spec.predicates)
        if pushed and layout.normalize_extended_json:
            wrapped = [{s: {"$type": "object"}} for name in filtered for s in names[name]]
            pushed = {"$or": [pushed, *wrapped]}
        frame = self._documents.scan(
            DocumentScan(
                collection=collection,
                filter=pushed,
                projection=DocumentScan.projection_of(chain.from_iterable(names.values())),
                columns=tuple(requested),
                normalize_extended_json=layout.normalize_extended_json,
                schema=DocumentReadSchema.of(columns, table=collection),
                naming=partial(_ModelNaming, names, collection),
            )
        )
        return PolarsDeclaredRead.of(spec, params_instance).apply(frame)


__all__ = ["MongoTableReader"]
