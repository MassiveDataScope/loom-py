"""MongoDB batch processor — list[dict] → pl.DataFrame."""

from __future__ import annotations

import datetime
import decimal
import json
import logging
import re
from collections.abc import Collection, Iterator, Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from itertools import islice
from threading import Lock
from typing import Annotated, Any, cast

import msgspec
import polars as pl
from polars.datatypes import DataTypeClass

from loom.core.errors import InvalidValue
from loom.etl.declarative.source._specs import DynamoDBSourceSpec, ExtraFieldsMode, MongoSourceSpec
from loom.etl.engines.polars._cast import cast_expr
from loom.etl.engines.polars.dtype import frame_type_to_polars
from loom.etl.engines.polars.sources._mongo_bson import _is_bson_type, deep_normalize_for_json
from loom.etl.engines.polars.sources._serialization import (
    SerializationStats,
    _serialization_stats,
)
from loom.etl.event import ETLEvent, ETLKey, SchemaDrift
from loom.etl.schema._json_fit import Decimal as DecimalRule
from loom.etl.schema._json_fit import Misfit
from loom.etl.schema._schema import ColumnSchema, LoomDtype

_log = logging.getLogger(__name__)

_LIST_CLASSIFY_SAMPLE = 20
_MAX_NESTED_DEPTH = 64
_MAX_RISKY_ROWS_REPORTED = 5
_MAX_RISKY_NOTES_PER_ROW = 8
_SHAPE_SUMMARY_DEPTH = 8
_SHAPE_SUMMARY_LIMIT = 24
_EXTRA_COLUMN = "_extra"


def _json_default(obj: object) -> object:
    if isinstance(obj, (datetime.datetime, datetime.date)):
        return obj.isoformat()
    if isinstance(obj, bytes):
        return obj.hex()
    if _is_bson_type(obj):
        return deep_normalize_for_json(obj)
    _log.warning(ETLEvent.SOURCE_TYPE_STRINGIFIED, extra={ETLKey.VALUE_TYPE: type(obj).__name__})
    return str(obj)


_JSON_ENCODER = json.JSONEncoder(ensure_ascii=False, default=_json_default)


@dataclass(frozen=True, slots=True)
class _DocumentJson:
    """JSON text of document values; a value that cannot be serialised is None and counted."""

    stats: SerializationStats

    def text_of(self, value: Any) -> str | None:
        """Return the JSON text of *value*, or None when it is None or cannot be serialised."""
        if value is None:
            return None
        try:
            return _JSON_ENCODER.encode(value)
        except Exception as exc:  # noqa: BLE001
            self.stats.record(exc, value)
            return None

    def declared_text_of(self, value: Any) -> str | None:
        """Return a value declared as text: strings unchanged, anything else as normalised JSON."""
        if value is None:
            return None
        if isinstance(value, str):
            return value
        try:
            return _JSON_ENCODER.encode(deep_normalize_for_json(value))
        except Exception as exc:  # noqa: BLE001
            self.stats.record(exc, value)
            return None

    def series_of(self, name: str, values: list[Any]) -> pl.Series:
        """Return a String series holding the JSON text of each value."""
        return pl.Series(name=name, values=[self.text_of(v) for v in values], dtype=pl.String)

    def as_text(self, series: pl.Series) -> pl.Series:
        """Return *series* as String: nested values as JSON text, scalars cast."""
        if series.dtype == pl.String:
            return series
        if isinstance(series.dtype, (pl.Struct, pl.List, pl.Array)):
            return series.map_elements(self.text_of, return_dtype=pl.String)
        return series.cast(pl.String)

    def serialize_fields(self, batch: list[dict[str, Any]], fields: Collection[str]) -> None:
        """Write the JSON text over each non-null value of *fields* in *batch*."""
        for doc in batch:
            for name in fields:
                if name in doc and doc[name] is not None:
                    doc[name] = self.text_of(doc[name])


_document_json = _DocumentJson(_serialization_stats)


def _classify_value(v: Any) -> str:
    if v is None:
        return "null"
    if isinstance(v, bool):
        return "bool"
    if isinstance(v, int):
        return "int"
    if isinstance(v, float):
        return "float"
    if isinstance(v, str):
        return "str"
    if isinstance(v, bytes):
        return "bytes"
    if isinstance(v, (datetime.datetime, datetime.date)):
        return "datetime"
    if isinstance(v, dict):
        return "dict"
    if isinstance(v, list):
        return "null" if not v else _classify_list(v)
    return f"other:{type(v).__name__}"


def _classify_list(v: list[Any]) -> str:
    seen: set[str] = set()
    count = 0
    for item in v:
        if item is None:
            continue
        seen.add(_classify_value(item))
        count += 1
        if len(seen) > 1 or count >= _LIST_CLASSIFY_SAMPLE:
            break
    if not seen:
        return "list"
    return f"list[{next(iter(seen))}]" if len(seen) == 1 else "list[mixed]"


def _effective_type_set(ts: set[str]) -> set[str]:
    base = ts - {"int", "float"}
    return base | ({"numeric"} if ts & {"int", "float"} else set())


def _summarize_nested_shapes(
    value: Any, path: str = "$", depth: int = 0, limit: int = _SHAPE_SUMMARY_LIMIT
) -> list[str]:
    if depth >= _SHAPE_SUMMARY_DEPTH or limit <= 0:
        return []
    lines: list[str] = []
    if isinstance(value, dict):
        lines.append(f"{path}: dict keys={list(value.keys())}")
        remaining = limit - 1
        for key, item in value.items():
            if remaining <= 0:
                break
            nested = _summarize_nested_shapes(item, f"{path}.{key}", depth + 1, remaining)
            lines.extend(nested)
            remaining = limit - len(lines)
        return lines
    if isinstance(value, list):
        lines.append(f"{path}: list len={len(value)}")
        remaining = limit - 1
        for idx, item in enumerate(value[: min(len(value), remaining)]):
            nested = _summarize_nested_shapes(item, f"{path}[{idx}]", depth + 1, remaining)
            lines.extend(nested)
            remaining = limit - len(lines)
            if remaining <= 0:
                break
        return lines
    lines.append(f"{path}: {type(value).__name__}")
    return lines


class _ValueKind(StrEnum):
    SCALAR = "scalar"
    LIST = "list"
    STRUCT = "struct"


@dataclass(frozen=True, slots=True)
class _CanonicalFieldPlan:
    name: str
    plan: _CanonicalValuePlan


_UINT64_MAX = 2**64 - 1
_EPOCH_UTC = datetime.datetime(1970, 1, 1, tzinfo=datetime.UTC)
_MICROSECOND = datetime.timedelta(microseconds=1)
_NANOSECONDS_PER_TICK = {"ms": 1_000_000, "us": 1_000, "ns": 1}
_SUB_MICROSECOND_DIGITS = re.compile(r"(?<=[Tt ]\d{2}:\d{2}:\d{2}\.\d{6})\d+")
_SCALAR_TYPES: dict[DataTypeClass, Any] = {
    pl.Int8: Annotated[int, msgspec.Meta(ge=-(2**7), le=2**7 - 1)],
    pl.Int16: Annotated[int, msgspec.Meta(ge=-(2**15), le=2**15 - 1)],
    pl.Int32: Annotated[int, msgspec.Meta(ge=-(2**31), le=2**31 - 1)],
    pl.Int64: Annotated[int, msgspec.Meta(ge=-(2**63), le=2**63 - 1)],
    pl.UInt8: Annotated[int, msgspec.Meta(ge=0, le=2**8 - 1)],
    pl.UInt16: Annotated[int, msgspec.Meta(ge=0, le=2**16 - 1)],
    pl.UInt32: Annotated[int, msgspec.Meta(ge=0, le=2**32 - 1)],
    pl.UInt64: Annotated[int, msgspec.Meta(ge=0)],
    pl.Float32: float,
    pl.Float64: float,
    pl.Boolean: bool,
    pl.Date: datetime.date,
    pl.Datetime: datetime.datetime,
    pl.Time: datetime.time,
}


def _split_sub_microsecond(text: str) -> tuple[str, int]:
    """Split ISO datetime text at the microsecond.

    Python datetimes stop at microseconds, so digits below them are cut off
    here and returned as whole nanoseconds; digits below the nanosecond are
    dropped, which keeps the reading toward the past.

    Returns:
        The text with at most six fractional digits, and the nanoseconds the
        removed digits held.
    """
    match = _SUB_MICROSECOND_DIGITS.search(text)
    if match is None:
        return text, 0
    return text[: match.start()] + text[match.end() :], int(match.group()[:3].ljust(3, "0"))


@dataclass(slots=True)
class _BatchRefusals:
    count: int = 0
    rows: dict[int, list[str]] = field(default_factory=dict)
    notes: list[str] = field(default_factory=list)

    @property
    def can_note(self) -> bool:
        return (
            len(self.rows) < _MAX_RISKY_ROWS_REPORTED and len(self.notes) < _MAX_RISKY_NOTES_PER_ROW
        )

    def record(self, path: str, value: Any) -> None:
        self.count += 1
        if self.can_note:
            self.notes.append(f"{path}: refused {type(value).__name__}")

    def finish_row(self, index: int) -> None:
        if self.notes:
            self.rows[index], self.notes = self.notes, []


@dataclass(frozen=True, slots=True)
class _CanonicalValuePlan:
    kind: _ValueKind
    dtype: pl.DataType | DataTypeClass | None = None
    python_type: Any = None
    fields: tuple[_CanonicalFieldPlan, ...] = ()
    inner: _CanonicalValuePlan | None = None
    decimal_rule: DecimalRule | None = None

    @classmethod
    def of_dtype(cls, dtype: pl.DataType | DataTypeClass) -> _CanonicalValuePlan:
        if isinstance(dtype, pl.Struct):
            return cls(
                kind=_ValueKind.STRUCT,
                fields=tuple(
                    _CanonicalFieldPlan(name=field.name, plan=cls.of_dtype(field.dtype))
                    for field in dtype.fields
                ),
            )
        if isinstance(dtype, (pl.List, pl.Array)):
            return cls(kind=_ValueKind.LIST, inner=cls.of_dtype(dtype.inner))
        if isinstance(dtype, pl.Decimal):
            return cls(
                kind=_ValueKind.SCALAR,
                dtype=dtype,
                python_type=decimal.Decimal,
                decimal_rule=DecimalRule.of(dtype.precision, dtype.scale),
            )
        return cls(
            kind=_ValueKind.SCALAR, dtype=dtype, python_type=_SCALAR_TYPES.get(dtype.base_type())
        )

    @property
    def is_nested(self) -> bool:
        """Whether the value is a list or a struct."""
        return self.kind is not _ValueKind.SCALAR

    def canonical(self, value: Any, path: str, refusals: _BatchRefusals) -> Any:
        if value is None:
            return None
        if self.kind is _ValueKind.LIST:
            return self._coerce_list_items(value, path, refusals)
        if self.kind is _ValueKind.STRUCT:
            return self._coerce_struct_fields(value, path, refusals)
        if self.python_type is None:
            return None if isinstance(value, str) and not value.strip() else value

        converted = self._convert_scalar(value)
        if converted is None:
            refusals.record(path, value)
        return converted

    def _convert_scalar(self, value: Any) -> Any:
        if self.decimal_rule is not None:
            try:
                return self.decimal_rule.fit(str(value))
            except Misfit:
                return None
        sub_microsecond = 0
        if self.python_type is datetime.datetime and isinstance(value, str):
            value, sub_microsecond = _split_sub_microsecond(value)
        try:
            if self.python_type is datetime.date and isinstance(value, datetime.datetime):
                converted = value
            else:
                converted = msgspec.convert(value, self.python_type, strict=False)
            if isinstance(converted, datetime.datetime):
                return self._from_datetime(converted, sub_microsecond)
        except (msgspec.ValidationError, OverflowError):
            return None
        if self.dtype == pl.UInt64 and cast(int, converted) > _UINT64_MAX:
            return None
        return converted

    def _from_datetime(
        self, value: datetime.datetime, sub_microsecond: int
    ) -> datetime.date | int | None:
        """Return the UTC date or ticks of *value*; a naive value is UTC.

        Args:
            value: Datetime to normalise.
            sub_microsecond: Nanoseconds below the microsecond of *value*.

        Returns:
            The date for a date target at UTC midnight, the ticks for other targets,
            or None when the target cannot hold the value.

        Raises:
            OverflowError: When the UTC datetime is out of range.
        """
        utc = (
            value.replace(tzinfo=datetime.UTC)
            if value.tzinfo is None
            else value.astimezone(datetime.UTC)
        )
        if self.python_type is datetime.date:
            return utc.date() if utc.time() == datetime.time() else None
        return self._datetime_ticks(utc, sub_microsecond)

    def _datetime_ticks(self, utc: datetime.datetime, sub_microsecond: int) -> int | None:
        dtype = self.dtype
        unit = dtype.time_unit if isinstance(dtype, pl.Datetime) else "us"
        microseconds = (utc - _EPOCH_UTC) // _MICROSECOND
        ticks = (microseconds * 1_000 + sub_microsecond) // _NANOSECONDS_PER_TICK[unit]
        return ticks if -(2**63) <= ticks < 2**63 else None

    def _coerce_list_items(self, value: Any, path: str, refusals: _BatchRefusals) -> Any:
        if not isinstance(value, list):
            return None
        if self.inner is None:
            return value
        return [
            self.inner.canonical(item, f"{path}[{idx}]" if refusals.can_note else "", refusals)
            for idx, item in enumerate(value)
        ]

    def _coerce_struct_fields(self, value: Any, path: str, refusals: _BatchRefusals) -> Any:
        if not isinstance(value, dict):
            return None
        declared = {field.name for field in self.fields}
        extra = sorted(k for k in value if k not in declared)
        if extra:
            _log.warning(ETLEvent.SOURCE_SUBFIELDS_DROPPED, extra={ETLKey.COLUMNS: extra})
        return {
            field.name: field.plan.canonical(
                value.get(field.name), f"{path}.{field.name}" if refusals.can_note else "", refusals
            )
            for field in self.fields
        }

    def shape_notes(self, value: Any, path: str) -> Iterator[str]:
        if value is None or not self.is_nested:
            return
        if self.kind is _ValueKind.LIST:
            if not isinstance(value, list):
                yield f"{path}: expected list got {type(value).__name__}"
            elif self.inner is not None:
                for idx, item in enumerate(value[:5]):
                    yield from self.inner.shape_notes(item, f"{path}[{idx}]")
            return
        if not isinstance(value, dict):
            yield f"{path}: expected struct got {type(value).__name__}"
            return
        extra = sorted(value.keys() - {field.name for field in self.fields})
        if extra:
            yield f"{path}: extra key(s) {extra!r}"
        for child in self.fields:
            if child.name in value:
                yield from child.plan.shape_notes(value[child.name], f"{path}.{child.name}")


@dataclass(frozen=True, slots=True)
class _SchemaPlan:
    """Conversion and conflict handling for columns with a target dtype."""

    dtypes: Mapping[str, pl.DataType | DataTypeClass]
    columns: Mapping[str, _CanonicalValuePlan]

    @classmethod
    def from_dtypes(cls, dtypes: Mapping[str, pl.DataType | DataTypeClass]) -> _SchemaPlan:
        return cls(
            dict(dtypes),
            {name: _CanonicalValuePlan.of_dtype(dtype) for name, dtype in dtypes.items()},
        )

    @property
    def typed_scalars(self) -> frozenset[str]:
        return frozenset(
            name for name, plan in self.columns.items() if plan.python_type is not None
        )

    @property
    def dtype_decided(self) -> frozenset[str]:
        return frozenset(name for name, plan in self.columns.items() if plan.is_nested)

    def canonicalize(
        self,
        batch: list[dict[str, Any]],
        table: str | None,
        *,
        declared_schema: Mapping[str, pl.DataType] | None = None,
        serialized_fields: set[str] | frozenset[str] = frozenset(),
    ) -> int:
        """Convert target columns and report refused values by row, up to the log cap."""
        if not self.columns:
            return 0
        columns = [
            (name, f"$.{name}", plan)
            for name, plan in self.columns.items()
            if name not in serialized_fields
        ]
        refusals = _BatchRefusals()
        for index, doc in enumerate(batch):
            for name, path, plan in columns:
                if name in doc:
                    doc[name] = plan.canonical(doc[name], path, refusals)
            refusals.finish_row(index)

        flagged = refusals.rows
        if declared_schema:
            self._flag_undeclared_shapes(batch, declared_schema, flagged)

        for notes in flagged.values():
            _log.warning(
                ETLEvent.SOURCE_ROW_FLAGGED,
                extra={ETLKey.TABLE: table, ETLKey.ISSUES: notes},
            )
        return refusals.count

    def _flag_undeclared_shapes(
        self,
        batch: list[dict[str, Any]],
        declared_schema: Mapping[str, pl.DataType],
        flagged: dict[int, list[str]],
    ) -> None:
        """Add shape notes to *flagged* for unflagged rows, up to the row cap."""
        for index, doc in enumerate(batch):
            if len(flagged) >= _MAX_RISKY_ROWS_REPORTED:
                break
            if index in flagged:
                continue
            notes = list(islice(self._shape_notes(doc, declared_schema), _MAX_RISKY_NOTES_PER_ROW))
            if notes:
                flagged[index] = notes

    def _shape_notes(
        self, doc: dict[str, Any], declared_schema: Mapping[str, pl.DataType]
    ) -> Iterator[str]:
        for name, value in doc.items():
            if name in declared_schema:
                plan = self.columns.get(name)
                if plan is not None and plan.is_nested:
                    yield from plan.shape_notes(value, f"$.{name}")
            elif isinstance(value, (dict, list)):
                yield f"$.{name}: undeclared complex {type(value).__name__}"

    def build_frame_by_column(self, batch: list[dict[str, Any]]) -> pl.DataFrame:
        """Build a frame column by column, as JSON text where a column cannot be built."""
        if not batch:
            return pl.DataFrame()
        names = list(dict.fromkeys(k for doc in batch for k in doc))
        return pl.DataFrame(
            [self._column(name, [doc.get(name) for doc in batch]) for name in names]
        )

    def _column(self, name: str, values: list[Any]) -> pl.Series:
        try:
            series = pl.Series(name=name, values=values)
        except (pl.exceptions.ComputeError, pl.exceptions.SchemaError, TypeError):
            series = _document_json.series_of(name, values)
        override = self.dtypes.get(name)
        if override is None or series.dtype == override:
            return series
        if override == pl.String and isinstance(series.dtype, (pl.Struct, pl.List, pl.Array)):
            return _document_json.series_of(name, values)
        try:
            cast = cast_expr(pl.col(name), series.dtype, override, strict=False)
            return series.to_frame().select(cast.alias(name)).to_series()
        except Exception as exc:
            _log.debug(
                ETLEvent.SOURCE_CAST_SKIPPED,
                extra={ETLKey.COLUMNS: [name]},
                exc_info=exc,
            )
            return series


@dataclass(frozen=True, slots=True)
class DocumentReadSchema:
    """Shape batches and register columns for a declared document read."""

    dtypes: dict[str, pl.DataType]
    string_fields: frozenset[str]
    mode: ExtraFieldsMode
    table: str

    @classmethod
    def from_spec(
        cls, spec: MongoSourceSpec | DynamoDBSourceSpec, *, table: str
    ) -> DocumentReadSchema | None:
        """Resolve the source declaration, returning None for a schemaless read."""
        schema = spec.read_schema
        if not schema:
            return None
        if spec.columns:
            declared = {column.name: column for column in schema}
            schema = tuple(declared[name] for name in spec.columns)
        mode = ExtraFieldsMode.IGNORE if spec.columns else spec.extra_fields_mode
        return cls.of(schema, table=table, mode=mode)

    @classmethod
    def of(
        cls,
        columns: tuple[ColumnSchema, ...],
        *,
        table: str,
        mode: ExtraFieldsMode = ExtraFieldsMode.IGNORE,
    ) -> DocumentReadSchema:
        """Read *columns*, in that order, from the documents of *table*."""
        return cls(
            dtypes={column.name: frame_type_to_polars(column.dtype) for column in columns},
            string_fields=frozenset(
                column.name for column in columns if column.dtype == LoomDtype.UTF8
            ),
            mode=mode,
            table=table,
        )

    @property
    def registered(self) -> dict[str, pl.DataType]:
        """Return the schema registered with the scan plugin."""
        schema = dict(self.dtypes)
        if self.mode == ExtraFieldsMode.CAPTURE:
            schema[_EXTRA_COLUMN] = pl.String()
        return schema

    def apply(self, df: pl.DataFrame) -> pl.DataFrame:
        """Pad missing registered fields, handle extras, and restore registered order."""
        missing = [
            pl.lit(None, dtype=dtype).alias(name)
            for name, dtype in self.dtypes.items()
            if name not in df.columns
        ]
        if missing:
            df = df.with_columns(missing)

        extra_cols = [c for c in df.columns if c not in self.dtypes]
        if extra_cols:
            if self.mode == ExtraFieldsMode.ERROR:
                raise InvalidValue(
                    f"{self.table}: documents contain fields not declared in the schema. "
                    "Use on_extra_fields('ignore'), ('warn'), or ('capture') to suppress."
                )
            if self.mode == ExtraFieldsMode.WARN:
                _log.warning(
                    ETLEvent.SOURCE_SCHEMA_DRIFTED,
                    extra={
                        ETLKey.TABLE: self.table,
                        ETLKey.COLUMNS: extra_cols,
                        ETLKey.DRIFT: SchemaDrift.UNDECLARED_FIELDS_DROPPED,
                    },
                )
            if self.mode == ExtraFieldsMode.CAPTURE:
                extra_struct = pl.struct([df[c] for c in extra_cols])
                extra_series = extra_struct.map_elements(
                    _document_json.text_of, return_dtype=pl.String
                ).alias(_EXTRA_COLUMN)
                df = df[[c for c in df.columns if c not in extra_cols]].with_columns(extra_series)
            else:
                df = df[[c for c in df.columns if c not in extra_cols]]

        if self.mode == ExtraFieldsMode.CAPTURE and _EXTRA_COLUMN not in df.columns:
            df = df.with_columns(pl.lit(None, pl.String()).alias(_EXTRA_COLUMN))

        output_cols = list(self.dtypes.keys()) + (
            [_EXTRA_COLUMN] if self.mode == ExtraFieldsMode.CAPTURE else []
        )
        return df if df.columns == output_cols else df[output_cols]


@dataclass(frozen=True, slots=True)
class InferredReadSchema:
    """Shape batches and register columns for a schemaless document read."""

    registered: dict[str, pl.DataType]
    table: str

    @classmethod
    def from_sample(
        cls, frame: pl.DataFrame, columns: tuple[str, ...], *, table: str
    ) -> InferredReadSchema:
        """Infer from the first batch, in selection order; a Null or absent column is String.

        A list of Null is a list of String.
        """
        schema = frame.schema
        registered: dict[str, pl.DataType] = {}
        for name in columns or schema:
            dtype = schema.get(name, pl.Null())
            if dtype == pl.Null:
                registered[name] = pl.String()
            elif dtype == pl.List(pl.Null):
                registered[name] = pl.List(pl.String())
            else:
                registered[name] = dtype
        return cls(registered, table)

    def apply(self, df: pl.DataFrame) -> pl.DataFrame:
        """Cast to the registered types, pad missing columns, drop and log the rest."""
        if not self.registered:
            return df
        exprs: list[pl.Expr | pl.Series] = []
        for col_name, target_dtype in self.registered.items():
            if col_name not in df.columns:
                exprs.append(pl.lit(None, dtype=target_dtype).alias(col_name))
                continue
            col_dtype = df[col_name].dtype
            if col_dtype == target_dtype:
                continue
            if target_dtype == pl.String and isinstance(col_dtype, (pl.Struct, pl.List, pl.Array)):
                exprs.append(_document_json.as_text(df[col_name]).alias(col_name))
            elif col_dtype != pl.String:
                cast = cast_expr(pl.col(col_name), col_dtype, target_dtype, strict=False)
                exprs.append(cast.alias(col_name))
        if exprs:
            df = df.with_columns(exprs)
        new_cols = [c for c in df.columns if c not in self.registered]
        if new_cols:
            _log.warning(
                ETLEvent.SOURCE_SCHEMA_DRIFTED,
                extra={
                    ETLKey.TABLE: self.table,
                    ETLKey.COLUMNS: sorted(new_cols),
                    ETLKey.DRIFT: SchemaDrift.FIELDS_DROPPED,
                },
            )
        return df[list(self.registered.keys())]


class _FieldDrift:
    """Track fields observed across batches and collections of the same lazy read."""

    def __init__(self) -> None:
        self._lock = Lock()
        self._observed_fields: frozenset[str] | None = None

    def observe(self, batch: list[dict[str, Any]], table: str | None) -> None:
        """Warn when fields appear or disappear relative to the first batch seen."""
        current_fields = frozenset(k for doc in batch for k in doc)
        with self._lock:
            if self._observed_fields is None:
                self._observed_fields = current_fields
                return
            new_fields = current_fields - self._observed_fields
            dropped_fields = self._observed_fields - current_fields
            if new_fields:
                self._observed_fields |= new_fields
        if new_fields:
            _log.warning(
                ETLEvent.SOURCE_SCHEMA_DRIFTED,
                extra={
                    ETLKey.TABLE: table,
                    ETLKey.COLUMNS: sorted(new_fields),
                    ETLKey.DRIFT: SchemaDrift.FIELDS_APPEARED,
                },
            )
        if dropped_fields:
            _log.warning(
                ETLEvent.SOURCE_SCHEMA_DRIFTED,
                extra={
                    ETLKey.TABLE: table,
                    ETLKey.COLUMNS: sorted(dropped_fields),
                    ETLKey.DRIFT: SchemaDrift.FIELDS_ABSENT,
                },
            )


class BatchFieldTypes:
    """The types each field of one batch holds, read without changing the batch."""

    def __init__(
        self,
        batch: list[dict[str, Any]],
        *,
        declared: Collection[str],
        typed_scalars: frozenset[str],
    ) -> None:
        self._declared = declared
        self._typed_scalars = typed_scalars
        self.undeclared_complex_fields: set[str] = set()
        self._root_types: dict[str, set[str]] = {}
        self._sub_tags: dict[str, dict[str, set[str]]] = {}
        self._complex_roots: set[str] = set()
        for doc in batch:
            self._classify(doc)

    def _classify(self, doc: dict[str, Any]) -> None:
        for name, value in doc.items():
            if name in self._typed_scalars:
                continue
            tag = _classify_value(value)
            if tag != "null":
                self._root_types.setdefault(name, set()).add(tag)
            if not isinstance(value, (dict, list)):
                continue
            if self._declared and name not in self._declared:
                self.undeclared_complex_fields.add(name)
            self._record_tags(self._sub_tags.setdefault(name, {}), name, "$", value, 0)

    def _record_tags(
        self, tags: dict[str, set[str]], root: str, path: str, value: Any, depth: int
    ) -> None:
        if depth >= _MAX_NESTED_DEPTH:
            tags.setdefault(path, set()).add("depth_cap")
            return
        if value is None:
            return
        if isinstance(value, dict):
            self._complex_roots.add(root)
            tags.setdefault(path, set()).add("dict")
            for key, item in value.items():
                self._record_tags(tags, root, f"{path}.{key}", item, depth + 1)
            return
        if isinstance(value, list):
            if any(isinstance(item, dict) for item in value):
                self._complex_roots.add(root)
            tags.setdefault(path, set()).add("list")
            for item in value:
                self._record_tags(tags, root, f"{path}[]", item, depth + 1)
            return
        tags.setdefault(path, set()).add(_classify_value(value))

    @property
    def root_conflicts(self) -> set[str]:
        """Return fields with incompatible types at the root."""
        return {
            name for name, tags in self._root_types.items() if len(_effective_type_set(tags)) > 1
        }

    @property
    def nested_conflicts(self) -> set[str]:
        """Return complex fields whose only incompatible types sit along a nested path."""
        return {
            name
            for name, paths in self._sub_tags.items()
            if name in self._complex_roots
            and any(len(_effective_type_set(tags)) > 1 for tags in paths.values())
        } - self.root_conflicts


class MongoBatchProcessor:
    """Transform a list[dict] batch into a pl.DataFrame.

    Handles pre-serialization of declared/explicit JSON fields, type-conflict
    detection and serialization, and DataFrame construction with schema hints.
    Schema alignment and extra-field handling are delegated to the caller.

    Not thread-safe: designed for single-threaded use inside a Polars scan plugin.

    Args:
        declared_schema: Schema that supplies dtype overrides and String fields to serialize.
        table: Table or collection named in schemaless read logs.
        field_drift: Baseline shared across processors for the same lazy read.
    """

    def __init__(
        self,
        *,
        declared_schema: DocumentReadSchema | None = None,
        table: str | None = None,
        field_drift: _FieldDrift | None = None,
    ) -> None:
        self._schema_str_fields = declared_schema.string_fields if declared_schema else frozenset()
        self._declared_schema = declared_schema
        self._table = declared_schema.table if declared_schema else table
        self._str_coercion_warned = False
        self._plan = _SchemaPlan.from_dtypes({})
        self._refused_values = 0
        self._field_drift = field_drift if field_drift is not None else _FieldDrift()

    def build_frame(
        self,
        batch: list[dict[str, Any]],
        fallback_schema: dict[str, pl.DataType] | None = None,
    ) -> pl.DataFrame:
        if not batch:
            return pl.DataFrame()
        declared_dtypes = self._declared_schema.dtypes if self._declared_schema else None
        dtypes = declared_dtypes if declared_dtypes is not None else fallback_schema or {}
        if dtypes != self._plan.dtypes:
            self._plan = _SchemaPlan.from_dtypes(dtypes)
        self._field_drift.observe(batch, self._table)
        self._serialize_string_fields(batch)
        field_types = BatchFieldTypes(
            batch, declared=self._plan.columns, typed_scalars=self._plan.typed_scalars
        )
        to_serialize = self._report_conflicts(field_types, self._plan.dtype_decided)
        if to_serialize:
            _document_json.serialize_fields(batch, to_serialize)
        self._refused_values += self._plan.canonicalize(
            batch,
            self._table,
            declared_schema=declared_dtypes,
            serialized_fields=to_serialize,
        )
        return self._to_dataframe(batch)

    @property
    def refused_values(self) -> int:
        """Count values refused by this processor."""
        return self._refused_values

    def _serialize_string_fields(self, batch: list[dict[str, Any]]) -> None:
        if not self._schema_str_fields:
            return
        complex_fields: set[str] = set()
        for doc in batch:
            for name in self._schema_str_fields:
                if name not in doc:
                    continue
                value = doc[name]
                if isinstance(value, (dict, list)):
                    complex_fields.add(name)
                doc[name] = _document_json.declared_text_of(value)
        if complex_fields and not self._str_coercion_warned:
            _log.debug(
                ETLEvent.SOURCE_STRING_FIELDS_SERIALISED,
                extra={ETLKey.TABLE: self._table, ETLKey.COLUMNS: sorted(complex_fields)},
            )
            self._str_coercion_warned = True

    def _report_conflicts(
        self, field_types: BatchFieldTypes, protected: frozenset[str]
    ) -> set[str]:
        root = field_types.root_conflicts
        nested = field_types.nested_conflicts
        undeclared = field_types.undeclared_complex_fields
        to_serialize = (root | nested | undeclared) - protected
        for fields, drift in (
            (root, SchemaDrift.TYPES_CONFLICTED),
            (nested, SchemaDrift.NESTED_TYPES_CONFLICTED),
        ):
            if drifted := to_serialize & fields:
                _log.warning(
                    ETLEvent.SOURCE_SCHEMA_DRIFTED,
                    extra={
                        ETLKey.TABLE: self._table,
                        ETLKey.COLUMNS: sorted(drifted),
                        ETLKey.DRIFT: drift,
                    },
                )
        if extras_only := (to_serialize & undeclared) - root - nested:
            _log.debug(
                ETLEvent.SOURCE_UNDECLARED_FIELDS_SERIALISED,
                extra={ETLKey.TABLE: self._table, ETLKey.COLUMNS: sorted(extras_only)},
            )
        if skipped := (root | nested) & protected:
            _log.warning(
                ETLEvent.SOURCE_CONFLICT_DEFERRED,
                extra={ETLKey.TABLE: self._table, ETLKey.COLUMNS: sorted(skipped)},
            )
        return to_serialize

    def _to_dataframe(self, batch: list[dict[str, Any]]) -> pl.DataFrame:
        try:
            return pl.from_dicts(
                batch,
                schema_overrides=self._plan.dtypes or None,
                strict=False,
                infer_schema_length=None,
            )
        except (pl.exceptions.ComputeError, pl.exceptions.SchemaError, TypeError):
            if batch:
                _log.warning(
                    ETLEvent.SOURCE_FRAME_BUILD_FELL_BACK,
                    extra={
                        ETLKey.TABLE: self._table,
                        ETLKey.SHAPE: _summarize_nested_shapes(batch[0]),
                    },
                )
            return self._plan.build_frame_by_column(batch)


__all__ = [
    "DocumentReadSchema",
    "InferredReadSchema",
    "MongoBatchProcessor",
]
