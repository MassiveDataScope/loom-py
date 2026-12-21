"""Normalized source spec types — one frozen dataclass per source kind.

Internal module — import from :mod:`loom.etl.declarative.source`.

Each spec carries exactly the fields required by the compiler and backends.
Specs are produced by the builder ``_to_spec()`` methods and consumed by the
compiler and executor; they are never constructed directly in user code.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from typing import TYPE_CHECKING, ClassVar

from loom.core.errors import InvalidValue
from loom.core.expr.nodes import ExprNode
from loom.etl.declarative._declared_table import ModelBoundSpec
from loom.etl.declarative._format import Format
from loom.etl.declarative._located import LocatedSpec
from loom.etl.declarative._read_options import ReadOptions
from loom.etl.declarative._temp_scope import TempScope
from loom.etl.declarative.expr._predicate_dialect import PredicateRefs
from loom.etl.declarative.expr._refs import TableRef
from loom.etl.event import ETLKey
from loom.etl.schema._json_fit import JsonMismatch
from loom.etl.schema._schema import ColumnSchema, FrameType

if TYPE_CHECKING:
    from loom.etl.declarative.expr._params import ParamExpr


class ExtraFieldsMode(StrEnum):
    """How a source handles fields its declared schema does not cover."""

    IGNORE = "ignore"
    WARN = "warn"
    CAPTURE = "capture"
    ERROR = "error"

    @classmethod
    def _missing_(cls, value: object) -> ExtraFieldsMode:
        """Refuse a value that names no mode.

        Raises:
            InvalidValue: Always, listing the valid modes.
        """
        raise InvalidValue(
            "on_extra_fields mode is not valid. "
            f"Choose one of: {sorted(mode.value for mode in cls)}"
        )


class SourceKind(StrEnum):
    """Physical kind of an ETL source."""

    TABLE = "table"
    FILE = "file"
    TEMP = "temp"
    CLICKHOUSE = "clickhouse"
    MONGO = "mongo"
    DYNAMODB = "dynamodb"


@dataclass(frozen=True)
class JsonColumnSpec:
    """Declares that a string column contains JSON to be decoded at read time.

    Produced by :meth:`~loom.etl.declarative.source.FromTable.parse_json` and
    :meth:`~loom.etl.declarative.source.FromFile.parse_json`.
    Consumed by backend readers — never constructed directly in user code.

    Args:
        column:    Name of the string column that holds the JSON payload.
        frame_type: Target :data:`~loom.etl.schema.FrameType` to decode into.
        on_mismatch: Whether a document that does not match fails or becomes null.
    """

    column: str
    frame_type: FrameType
    on_mismatch: JsonMismatch = JsonMismatch.FAIL


@dataclass(frozen=True)
class ProjectedSourceSpec(LocatedSpec):
    """What every source that selects columns and casts a schema shares.

    Args:
        columns: Column names the step receives; empty means every column.
        schema: User-declared schema cast at read time. Table, file and
            ClickHouse sources pass through extra columns.
    """

    columns: tuple[str, ...] = field(default=(), kw_only=True)
    schema: tuple[ColumnSchema, ...] = field(default=(), kw_only=True)

    @property
    def full_schema(self) -> tuple[ColumnSchema, ...]:
        """The schema of the source before the column selection."""
        return self.schema

    @property
    def undeclared_columns(self) -> tuple[str, ...]:
        """Selected names absent from the declared schema, in selection order."""
        if not self.schema or not self.columns:
            return ()
        declared = {column.name for column in self.schema}
        return tuple(name for name in self.columns if name not in declared)

    def require_declared_columns(self, source: str) -> None:
        """Refuse a selected column that the declared schema lacks.

        Raises:
            InvalidValue: When a selected column is absent from the declared schema.
        """
        if undeclared := self.undeclared_columns:
            raise InvalidValue(
                f"{source}: columns {undeclared} are absent from the declared schema."
            )

    @property
    def read_schema(self) -> tuple[ColumnSchema, ...]:
        """The schema cast at read time: the full one, limited to the selected columns."""
        if not self.columns:
            return self.full_schema
        return tuple(column for column in self.full_schema if column.name in self.columns)


@dataclass(frozen=True, kw_only=True)
class TableSourceSpec(ModelBoundSpec, ProjectedSourceSpec):
    """Normalized internal representation of a Delta table ETL source.

    Produced by :meth:`~loom.etl.declarative.source.FromTable._to_spec`.
    Consumed by the compiler and executor — never exposed in user code.

    Args:
        alias:        Name matching the ``execute()`` parameter.
        table_ref:    Logical table reference.
        predicates:   Compiled predicate nodes from ``.where()``.
        columns:      Column names to project at scan time.  When non-empty,
                      only these columns are read from storage — all other
                      columns are discarded before the frame reaches
                      ``execute()``.  The projection is pushed down to the
                      Parquet row-group scanner, reducing I/O.
        schema:       Optional user-declared schema applied at read time via
                      ``with_columns(cast(...))``; casts each declared column to
                      its :class:`~loom.etl.schema.LoomDtype`.  Extra columns
                      in the source pass through untouched.
        json_columns: JSON decode specs applied at read time.
        model:        The model the source was declared with, ``None`` otherwise.
                      It gives the read schema; the compiler translates it and
                      checks the columns the source names against it.
    """

    alias: str
    predicates: tuple[ExprNode, ...] = field(default_factory=tuple)
    json_columns: tuple[JsonColumnSpec, ...] = field(default_factory=tuple)

    @property
    def full_schema(self) -> tuple[ColumnSchema, ...]:
        """The model's lake schema, else the declared one."""
        table = self.model_table
        return self.schema if table is None else table.schema

    @property
    def declared_columns(self) -> Mapping[str, tuple[str, ...]]:
        """The model columns this source names, by the call that names them."""
        return {
            "columns": self.columns,
            "where": PredicateRefs(self.predicates).columns,
            "parse_json": tuple(spec.column for spec in self.json_columns),
        }

    @property
    def kind(self) -> SourceKind:
        """Physical kind — always :attr:`SourceKind.TABLE`."""
        return SourceKind.TABLE

    @property
    def declared_params(self) -> tuple[ParamExpr, ...]:
        """The run parameter references this source names."""
        return PredicateRefs(self.predicates).params

    @property
    def format(self) -> Format:
        """I/O format — always :attr:`Format.DELTA` for table sources."""
        return Format.DELTA


@dataclass(frozen=True, kw_only=True)
class FileSourceSpec(ProjectedSourceSpec):
    """Normalized internal representation of a file-based ETL source.

    Produced by :meth:`~loom.etl.declarative.source.FromFile._to_spec`.
    Consumed by the compiler and executor — never exposed in user code.

    Args:
        alias:        Name matching the ``execute()`` parameter.
        path:         Literal file path/template, or logical alias when
                      ``is_alias=True``.
        format:       I/O format (CSV, JSON, XLSX, Parquet).
        is_alias:     When ``True``, *path* is a logical alias resolved via
                      :class:`~loom.etl.storage.FileLocator` at runtime.
                      Set automatically by :meth:`~loom.etl.declarative.source.FromFile.from_alias`.
        read_options: Format-specific read options set via ``.with_options()``.
        columns:      Column names the step receives.  Lazy formats (CSV,
                      JSON, Parquet) push the selection to the scan; XLSX
                      is read whole and then selected.
        schema:       Optional user-declared schema applied at read time via
                      column-level casts.
        json_columns: JSON decode specs applied at read time.
    """

    ALIAS_CONSTRUCTOR: ClassVar[str] = "FromFile.from_alias"
    location_key: ClassVar[ETLKey | None] = ETLKey.URI

    alias: str
    path: str
    format: Format
    is_alias: bool = False
    read_options: ReadOptions | None = None
    json_columns: tuple[JsonColumnSpec, ...] = field(default_factory=tuple)

    @property
    def location(self) -> str:
        """The path or alias as declared."""
        return self.path

    @property
    def kind(self) -> SourceKind:
        """Physical kind — always :attr:`SourceKind.FILE`."""
        return SourceKind.FILE

    @property
    def declared_params(self) -> tuple[ParamExpr, ...]:
        """The run parameter references this source names."""
        return ()


@dataclass(frozen=True)
class TempSourceSpec:
    """Normalized internal representation of an intermediate (temp) ETL source.

    Produced by :meth:`~loom.etl.declarative.source.FromTemp._to_spec`.
    Consumed by the executor to retrieve data from
    :class:`~loom.etl.temp.TempStore`.

    Args:
        alias:     Name matching the ``execute()`` parameter.
        temp_name: Logical intermediate name matching
                   :class:`~loom.etl.declarative.target.IntoTemp`.
        writers:   Names of the fan-in steps that run before the reader, set when the
                   pipeline is compiled. Empty for an intermediate of one step.
        scope:     How long the intermediate lives, set when the pipeline is compiled.
    """

    alias: str
    temp_name: str
    writers: tuple[str, ...] = ()
    scope: TempScope | None = None

    @property
    def kind(self) -> SourceKind:
        """Physical kind — always :attr:`SourceKind.TEMP`."""
        return SourceKind.TEMP

    @property
    def declared_params(self) -> tuple[ParamExpr, ...]:
        """The run parameter references this source names."""
        return ()


@dataclass(frozen=True, kw_only=True)
class ClickHouseSourceSpec(ProjectedSourceSpec):
    """Normalized internal representation of a ClickHouse ETL source.

    Produced by :meth:`~loom.etl.declarative.source.FromClickHouse._to_spec`.
    Consumed by the executor and ClickHouse reader.
    """

    location_key: ClassVar[ETLKey | None] = ETLKey.TABLE

    alias: str
    table_ref: TableRef
    predicates: tuple[ExprNode, ...] = field(default_factory=tuple)
    distinct: bool = False
    allow_full_scan: bool = False

    @property
    def location(self) -> str:
        """The logical reference of the table."""
        return self.table_ref.ref

    @property
    def kind(self) -> SourceKind:
        """Physical kind — always :attr:`SourceKind.CLICKHOUSE`."""
        return SourceKind.CLICKHOUSE

    @property
    def declared_params(self) -> tuple[ParamExpr, ...]:
        """The run parameter references this source names."""
        return PredicateRefs(self.predicates).params


def validate_source_limit(limit: object) -> None:
    if not isinstance(limit, int):
        raise TypeError("limit must be an int")
    if limit < 1:
        raise InvalidValue("limit must be >= 1")


@dataclass(frozen=True, kw_only=True)
class MongoSourceSpec(ProjectedSourceSpec):
    """Normalized internal representation of a MongoDB ETL source.

    Produced by :meth:`~loom.etl.declarative.source.FromMongo._to_spec`.
    Consumed by the executor and the MongoDB reader of the engine.

    Args:
        alias:             Name matching the ``execute()`` parameter.
        collection:        MongoDB collection name.
        filter:            Optional predicate built with the col()/params DSL.
        columns:           Top-level fields to read. Empty reads all fields.
        schema:            Optional column schema — same contract as
                           :class:`~loom.etl.declarative.source.FromTable`.
                           Fields declared as :attr:`~loom.etl.schema.LoomDtype.UTF8`
                           are pre-serialized to JSON string when the MongoDB value
                           is a complex type (dict / list).
        extra_fields_mode: How to handle fields not covered by the schema.
            Inert when ``columns`` is set: the read is closed to the named columns.
        normalize_extended_json: Flatten literal Extended JSON wrappers stored
                           as data into plain values during normalization.
        batch_size:        Pymongo cursor batch size.
        limit:             Hard limit on documents returned (dev/CI only).
    """

    alias: str
    collection: str
    filter: ExprNode | None = None
    extra_fields_mode: ExtraFieldsMode = ExtraFieldsMode.IGNORE
    normalize_extended_json: bool = False
    batch_size: int = 2_000
    limit: int | None = None

    def __post_init__(self) -> None:
        if (
            isinstance(self.batch_size, bool)
            or not isinstance(self.batch_size, int)
            or not 1 <= self.batch_size <= 50_000
        ):
            raise InvalidValue("MongoSourceSpec.batch_size must be an integer between 1 and 50000")
        if self.limit is not None:
            validate_source_limit(self.limit)
        self.require_declared_columns(self.collection)

    @property
    def kind(self) -> SourceKind:
        """Physical kind — always :attr:`SourceKind.MONGO`."""
        return SourceKind.MONGO

    @property
    def declared_params(self) -> tuple[ParamExpr, ...]:
        """The run parameter references this source names."""
        return () if self.filter is None else PredicateRefs((self.filter,)).params


@dataclass(frozen=True, kw_only=True)
class DynamoDBSourceSpec(ProjectedSourceSpec):
    """Normalized internal representation of a DynamoDB ETL source.

    Produced by :meth:`~loom.etl.declarative.source.FromDynamoDB._to_spec`.
    Consumed by the executor and
    the DynamoDB reader of the engine.

    Args:
        alias:             Name matching the ``execute()`` parameter.
        table:             DynamoDB table name.
        filter:            Optional predicate built with the col()/params DSL,
                           pushed down as a ``FilterExpression``.
        columns:           Attribute names sent as a ``ProjectionExpression``.
                           Empty reads all attributes.
        schema:            Optional column schema — same contract as
                           :class:`~loom.etl.declarative.source.FromTable`.
                           Fields declared as :attr:`~loom.etl.schema.LoomDtype.UTF8`
                           are pre-serialized to JSON string when the DynamoDB
                           value is a complex type (map / list).
        extra_fields_mode: How to handle attributes not covered by the schema.
            Inert when ``columns`` is set: the read is closed to the named columns.
        batch_size:        Scan page size (DynamoDB ``Limit`` per page).
        limit:             Hard limit on items returned (dev/CI only),
                           enforced globally across scan segments.
        consistent_read:   Use strongly consistent scan reads.
        total_segments:    When set, enables parallel ``Scan`` with this many
                           ``TotalSegments`` (one worker thread per segment).

    Raises:
        InvalidValue: When ``batch_size`` is outside 1..10 000 or
            ``total_segments`` is set outside 2..64, or a selected column is
            missing from the declared schema.
    """

    alias: str
    table: str
    filter: ExprNode | None = None
    extra_fields_mode: ExtraFieldsMode = ExtraFieldsMode.IGNORE
    batch_size: int = 1_000
    limit: int | None = None
    consistent_read: bool = False
    total_segments: int | None = None

    def __post_init__(self) -> None:
        if (
            isinstance(self.batch_size, bool)
            or not isinstance(self.batch_size, int)
            or not 1 <= self.batch_size <= 10_000
        ):
            raise InvalidValue(
                "DynamoDBSourceSpec.batch_size must be an integer between 1 and 10000"
            )
        if self.total_segments is not None and not 2 <= self.total_segments <= 64:
            raise InvalidValue("DynamoDBSourceSpec.total_segments must be between 2 and 64")
        if self.limit is not None:
            validate_source_limit(self.limit)
        self.require_declared_columns(self.table)

    @property
    def kind(self) -> SourceKind:
        """Physical kind — always :attr:`SourceKind.DYNAMODB`."""
        return SourceKind.DYNAMODB

    @property
    def declared_params(self) -> tuple[ParamExpr, ...]:
        """The run parameter references this source names."""
        return () if self.filter is None else PredicateRefs((self.filter,)).params


SourceSpec = (
    TableSourceSpec
    | FileSourceSpec
    | TempSourceSpec
    | MongoSourceSpec
    | ClickHouseSourceSpec
    | DynamoDBSourceSpec
)
