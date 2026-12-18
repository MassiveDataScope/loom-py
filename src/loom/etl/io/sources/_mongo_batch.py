"""MongoDB batch processor — list[dict] → pl.DataFrame."""

from __future__ import annotations

import datetime
import json
import logging
import re
from collections.abc import Collection, Iterator, Mapping
from dataclasses import dataclass, field
from itertools import islice
from threading import Lock
from typing import Annotated, Any, Literal, cast

import msgspec
import polars as pl
from polars.datatypes import DataTypeClass

from loom.core.errors import InvalidValue
from loom.etl.declarative.source._specs import DynamoDBSourceSpec, ExtraFieldsMode, MongoSourceSpec
from loom.etl.engines.polars._dtype import frame_type_to_polars
from loom.etl.event import EtlEvent, EtlKey, SchemaDrift
from loom.etl.io.sources._mongo_bson import _is_bson_type, deep_normalize_for_json
from loom.etl.io.sources._serialization import _record_serialization_failure
from loom.etl.schema._schema import LoomDtype

_log = logging.getLogger(__name__)

_LIST_CLASSIFY_SAMPLE = 20
_MAX_NESTED_DEPTH = 64
_MAX_RISKY_ROWS_REPORTED = 5
_MAX_RISKY_NOTES_PER_ROW = 8
_SHAPE_SUMMARY_DEPTH = 8
_SHAPE_SUMMARY_LIMIT = 24


def _json_default(obj: object) -> object:
    if isinstance(obj, (datetime.datetime, datetime.date)):
        return obj.isoformat()
    if isinstance(obj, bytes):
        return obj.hex()
    if _is_bson_type(obj):
        return deep_normalize_for_json(obj)
    _log.warning(EtlEvent.SOURCE_TYPE_STRINGIFIED, extra={EtlKey.VALUE_TYPE: type(obj).__name__})
    return str(obj)


def _json_dumps(obj: Any) -> str:
    return json.dumps(obj, default=_json_default, ensure_ascii=False)


def _safe_dumps(v: Any) -> str | None:
    if v is None:
        return None
    try:
        return _json_dumps(v)
    except Exception as exc:  # noqa: BLE001
        _record_serialization_failure(exc, v)
        return None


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


def _pre_serialize_value(v: Any) -> Any:
    if v is None:
        return None
    if isinstance(v, str):
        return v
    try:
        return _json_dumps(deep_normalize_for_json(v))
    except Exception as exc:  # noqa: BLE001
        _record_serialization_failure(exc, v)
        return None


def _series_to_json_string(s: pl.Series) -> pl.Series:
    if s.dtype == pl.String:
        return s
    if isinstance(s.dtype, (pl.Struct, pl.List, pl.Array)):
        return s.map_elements(_safe_dumps, return_dtype=pl.String)
    return s.cast(pl.String)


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


@dataclass(frozen=True, slots=True)
class _CanonicalFieldPlan:
    name: str
    plan: _CanonicalValuePlan


_UINT64_MAX = 2**64 - 1
_EPOCH_UTC = datetime.datetime(1970, 1, 1, tzinfo=datetime.UTC)
_MICROSECOND = datetime.timedelta(microseconds=1)
_NANOSECONDS_PER_TICK = {"ms": 1_000_000, "us": 1_000, "ns": 1}
_SUB_MICROSECOND_DIGITS = re.compile(r"(?<=[T ]\d{2}:\d{2}:\d{2}\.\d{6})\d+")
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
    kind: Literal["scalar", "list", "struct"]
    dtype: pl.DataType | DataTypeClass | None = None
    python_type: Any = None
    fields: tuple[_CanonicalFieldPlan, ...] = ()
    inner: _CanonicalValuePlan | None = None

    @classmethod
    def of_dtype(cls, dtype: pl.DataType | DataTypeClass) -> _CanonicalValuePlan:
        if isinstance(dtype, pl.Struct):
            return cls(
                kind="struct",
                fields=tuple(
                    _CanonicalFieldPlan(name=field.name, plan=cls.of_dtype(field.dtype))
                    for field in dtype.fields
                ),
            )
        if isinstance(dtype, (pl.List, pl.Array)):
            return cls(kind="list", inner=cls.of_dtype(dtype.inner))
        return cls(kind="scalar", dtype=dtype, python_type=_SCALAR_TYPES.get(dtype.base_type()))

    def canonical(self, value: Any, path: str, refusals: _BatchRefusals) -> Any:
        if value is None:
            return None
        if self.kind == "list":
            return self._coerce_list_items(value, path, refusals)
        if self.kind == "struct":
            return self._coerce_struct_fields(value, path, refusals)
        if self.python_type is None:
            return None if isinstance(value, str) and not value.strip() else value

        converted = self._convert_scalar(value)
        if converted is None:
            refusals.record(path, value)
        return converted

    def _convert_scalar(self, value: Any) -> Any:
        sub_microsecond = 0
        if self.python_type is datetime.datetime and isinstance(value, str):
            value, sub_microsecond = _split_sub_microsecond(value)
        try:
            if self.python_type is datetime.date and isinstance(value, datetime.datetime):
                converted = value
            else:
                converted = msgspec.convert(value, self.python_type, strict=False)
            if isinstance(converted, datetime.datetime):
                utc = (
                    converted.replace(tzinfo=datetime.UTC)
                    if converted.tzinfo is None
                    else converted.astimezone(datetime.UTC)
                )
                if self.python_type is datetime.date:
                    return utc.date() if utc.time() == datetime.time() else None
                return self._datetime_ticks(utc, sub_microsecond)
        except (msgspec.ValidationError, OverflowError):
            return None
        if self.dtype == pl.UInt64 and cast(int, converted) > _UINT64_MAX:
            return None
        return converted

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
            _log.warning(EtlEvent.SOURCE_SUBFIELDS_DROPPED, extra={EtlKey.COLUMNS: extra})
        return {
            field.name: field.plan.canonical(
                value.get(field.name), f"{path}.{field.name}" if refusals.can_note else "", refusals
            )
            for field in self.fields
        }

    def shape_notes(self, value: Any, path: str) -> Iterator[str]:
        if value is None or self.kind == "scalar":
            return
        if self.kind == "list":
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

    columns: Mapping[str, _CanonicalValuePlan]

    @classmethod
    def from_dtypes(cls, dtypes: Mapping[str, pl.DataType | DataTypeClass]) -> _SchemaPlan:
        return cls({name: _CanonicalValuePlan.of_dtype(dtype) for name, dtype in dtypes.items()})

    @property
    def typed_scalars(self) -> frozenset[str]:
        return frozenset(
            name for name, plan in self.columns.items() if plan.python_type is not None
        )

    @property
    def dtype_decided(self) -> frozenset[str]:
        return frozenset(name for name, plan in self.columns.items() if plan.kind != "scalar")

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
            for index, doc in enumerate(batch):
                if len(flagged) >= _MAX_RISKY_ROWS_REPORTED:
                    break
                if index in flagged:
                    continue
                notes = list(
                    islice(self._shape_notes(doc, declared_schema), _MAX_RISKY_NOTES_PER_ROW)
                )
                if notes:
                    flagged[index] = notes

        for notes in flagged.values():
            _log.warning(
                EtlEvent.SOURCE_ROW_FLAGGED,
                extra={EtlKey.TABLE: table, EtlKey.ISSUES: notes},
            )
        return refusals.count

    def _shape_notes(
        self, doc: dict[str, Any], declared_schema: Mapping[str, pl.DataType]
    ) -> Iterator[str]:
        for name, value in doc.items():
            if name in declared_schema:
                plan = self.columns.get(name)
                if plan is not None and plan.kind != "scalar":
                    yield from plan.shape_notes(value, f"$.{name}")
            elif isinstance(value, (dict, list)):
                yield f"$.{name}: undeclared complex {type(value).__name__}"


def _apply_series_override(
    s: pl.Series, k: str, values: list[Any], override: pl.DataType
) -> pl.Series:
    if s.dtype == override:
        return s
    if override == pl.String and isinstance(s.dtype, (pl.Struct, pl.List, pl.Array)):
        return pl.Series(name=k, values=[_safe_dumps(v) for v in values], dtype=pl.String)
    try:
        return s.cast(override, strict=False)
    except Exception as exc:
        _log.debug(
            EtlEvent.SOURCE_CAST_SKIPPED,
            extra={EtlKey.COLUMNS: [k]},
            exc_info=exc,
        )
        return s


def _build_frame_fallback(
    batch: list[dict[str, Any]],
    schema_overrides: dict[str, pl.DataType] | None = None,
) -> pl.DataFrame:
    if not batch:
        return pl.DataFrame()
    all_keys = list(dict.fromkeys(k for doc in batch for k in doc))
    cols = {k: [doc.get(k) for doc in batch] for k in all_keys}
    series_list = []
    for k in all_keys:
        try:
            s = pl.Series(name=k, values=cols[k])
        except (pl.exceptions.ComputeError, pl.exceptions.SchemaError, TypeError):
            s = pl.Series(name=k, values=[_safe_dumps(v) for v in cols[k]], dtype=pl.String)
        override = (schema_overrides or {}).get(k)
        if override is not None:
            s = _apply_series_override(s, k, cols[k], override)
        series_list.append(s)
    return pl.DataFrame(series_list)


def normalize_null_dtypes(schema: pl.Schema, columns: tuple[str, ...]) -> dict[str, pl.DataType]:
    """Normalize inferred types in selection order, treating absent fields as Null."""
    result: dict[str, pl.DataType] = {}
    for name in columns or schema:
        dtype = schema.get(name, pl.Null())
        if dtype == pl.Null:
            result[name] = pl.String()
        elif dtype == pl.List(pl.Null):
            result[name] = pl.List(pl.String())
        else:
            result[name] = dtype
    return result


def align_to_schema(
    df: pl.DataFrame,
    schema: dict[str, pl.DataType],
    table: str,
) -> pl.DataFrame:
    """Align a schemaless-path batch to the sample-inferred registered schema.

    Args:
        df:     Batch frame to align.
        schema: Registered schema (column → dtype).
        table:  Table or collection named in the records it logs.
    """
    if not schema:
        return df
    exprs: list[pl.Expr | pl.Series] = []
    for col_name, target_dtype in schema.items():
        if col_name not in df.columns:
            exprs.append(pl.lit(None, dtype=target_dtype).alias(col_name))
            continue
        col_dtype = df[col_name].dtype
        if col_dtype == target_dtype:
            continue
        if target_dtype == pl.String and isinstance(col_dtype, (pl.Struct, pl.List, pl.Array)):
            exprs.append(_series_to_json_string(df[col_name]).alias(col_name))
        elif col_dtype != pl.String:
            exprs.append(df[col_name].cast(target_dtype, strict=False).alias(col_name))
    if exprs:
        df = df.with_columns(exprs)
    new_cols = [c for c in df.columns if c not in schema]
    if new_cols:
        _log.warning(
            EtlEvent.SOURCE_SCHEMA_DRIFTED,
            extra={
                EtlKey.TABLE: table,
                EtlKey.COLUMNS: sorted(new_cols),
                EtlKey.DRIFT: SchemaDrift.FIELDS_DROPPED,
            },
        )
    return df[list(schema.keys())]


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
        dtypes = {col.name: frame_type_to_polars(col.dtype) for col in schema}
        return cls(
            dtypes={name: dtypes[name] for name in spec.columns} if spec.columns else dtypes,
            string_fields=frozenset(col.name for col in schema if col.dtype == LoomDtype.UTF8),
            mode=ExtraFieldsMode.IGNORE if spec.columns else spec.extra_fields_mode,
            table=table,
        )

    @property
    def registered(self) -> dict[str, pl.DataType]:
        """Return the schema registered with the scan plugin."""
        schema = dict(self.dtypes)
        if self.mode == ExtraFieldsMode.CAPTURE:
            schema["_extra"] = pl.String()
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
                    EtlEvent.SOURCE_SCHEMA_DRIFTED,
                    extra={
                        EtlKey.TABLE: self.table,
                        EtlKey.COLUMNS: extra_cols,
                        EtlKey.DRIFT: SchemaDrift.UNDECLARED_FIELDS_DROPPED,
                    },
                )
            if self.mode == ExtraFieldsMode.CAPTURE:
                extra_struct = pl.struct([df[c] for c in extra_cols])
                extra_series = extra_struct.map_elements(_safe_dumps, return_dtype=pl.String).alias(
                    "_extra"
                )
                df = df[[c for c in df.columns if c not in extra_cols]].with_columns(extra_series)
            else:
                df = df[[c for c in df.columns if c not in extra_cols]]

        if self.mode == ExtraFieldsMode.CAPTURE and "_extra" not in df.columns:
            df = df.with_columns(pl.lit(None, pl.String()).alias("_extra"))

        output_cols = list(self.dtypes.keys()) + (
            ["_extra"] if self.mode == ExtraFieldsMode.CAPTURE else []
        )
        return df if df.columns == output_cols else df[output_cols]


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
                EtlEvent.SOURCE_SCHEMA_DRIFTED,
                extra={
                    EtlKey.TABLE: table,
                    EtlKey.COLUMNS: sorted(new_fields),
                    EtlKey.DRIFT: SchemaDrift.FIELDS_APPEARED,
                },
            )
        if dropped_fields:
            _log.warning(
                EtlEvent.SOURCE_SCHEMA_DRIFTED,
                extra={
                    EtlKey.TABLE: table,
                    EtlKey.COLUMNS: sorted(dropped_fields),
                    EtlKey.DRIFT: SchemaDrift.FIELDS_ABSENT,
                },
            )


class BatchFieldTypes:
    """Classify one batch in place after serializing explicitly declared string fields."""

    def __init__(
        self,
        batch: list[dict[str, Any]],
        *,
        declared: Collection[str] = frozenset(),
        string_fields: frozenset[str] = frozenset(),
        typed_scalars: frozenset[str] = frozenset(),
    ) -> None:
        self._batch = batch
        self.complex_string_fields: set[str] = set()
        self.undeclared_complex_fields: set[str] = set()
        self._root_types: dict[str, set[str]] = {}
        self._sub_tags: dict[str, dict[str, set[str]]] = {}
        self._is_complex: dict[str, bool] = {}
        for doc in batch:
            self._preserialize_strings(doc, string_fields)
            self._classify_fields(doc, declared, typed_scalars)

    def _preserialize_strings(self, doc: dict[str, Any], string_fields: frozenset[str]) -> None:
        for name in string_fields:
            if name not in doc:
                continue
            value = doc[name]
            if isinstance(value, (dict, list)):
                self.complex_string_fields.add(name)
            doc[name] = _pre_serialize_value(value)

    def _classify_fields(
        self, doc: dict[str, Any], declared: Collection[str], typed_scalars: frozenset[str]
    ) -> None:
        for name, value in doc.items():
            if name in typed_scalars:
                continue
            tag = _classify_value(value)
            if tag != "null":
                self._root_types.setdefault(name, set()).add(tag)
            if not isinstance(value, (dict, list)):
                continue
            if declared and name not in declared:
                self.undeclared_complex_fields.add(name)
            self._record_value_tags(self._sub_tags.setdefault(name, {}), name, "$", value, 0)

    def _record_value_tags(
        self,
        tags: dict[str, set[str]],
        root_key: str,
        sub_path: str,
        value: Any,
        depth: int,
    ) -> None:
        if depth >= _MAX_NESTED_DEPTH:
            tags.setdefault(sub_path, set()).add("depth_cap")
            return
        if value is None:
            return
        if isinstance(value, dict):
            self._is_complex[root_key] = True
            tags.setdefault(sub_path, set()).add("dict")
            for sk, sv in value.items():
                self._record_value_tags(tags, root_key, f"{sub_path}.{sk}", sv, depth + 1)
            return
        if isinstance(value, list):
            self._is_complex[root_key] = self._is_complex.get(root_key, False) or any(
                isinstance(item, dict) for item in value
            )
            tags.setdefault(sub_path, set()).add("list")
            for item in value:
                self._record_value_tags(tags, root_key, f"{sub_path}[]", item, depth + 1)
            return
        tags.setdefault(sub_path, set()).add(_classify_value(value))

    @property
    def root_conflicts(self) -> set[str]:
        """Return fields with incompatible types at the root."""
        return {
            name for name, tags in self._root_types.items() if len(_effective_type_set(tags)) > 1
        }

    @property
    def nested_conflicts(self) -> set[str]:
        """Return complex fields with incompatible types along a nested path."""
        return {
            name
            for name, paths in self._sub_tags.items()
            if self._is_complex.get(name, False)
            and any(len(_effective_type_set(tags)) > 1 for tags in paths.values())
        }

    def resolve_conflicts(self, protected: frozenset[str], *, table: str | None) -> set[str]:
        """Report conflicts and return fields that should be serialized."""
        all_conflicted = self.root_conflicts
        all_nested = self.nested_conflicts - all_conflicted
        to_serialize = (all_conflicted | all_nested | self.undeclared_complex_fields) - protected
        skipped = (all_conflicted | all_nested) & protected

        if to_serialize & all_conflicted:
            _log.warning(
                EtlEvent.SOURCE_SCHEMA_DRIFTED,
                extra={
                    EtlKey.TABLE: table,
                    EtlKey.COLUMNS: sorted(to_serialize & all_conflicted),
                    EtlKey.DRIFT: SchemaDrift.TYPES_CONFLICTED,
                },
            )
        if to_serialize & all_nested:
            _log.warning(
                EtlEvent.SOURCE_SCHEMA_DRIFTED,
                extra={
                    EtlKey.TABLE: table,
                    EtlKey.COLUMNS: sorted(to_serialize & all_nested),
                    EtlKey.DRIFT: SchemaDrift.NESTED_TYPES_CONFLICTED,
                },
            )
        extras_only = (to_serialize & self.undeclared_complex_fields) - all_conflicted - all_nested
        if extras_only:
            _log.debug(
                EtlEvent.SOURCE_UNDECLARED_FIELDS_SERIALISED,
                extra={EtlKey.TABLE: table, EtlKey.COLUMNS: sorted(extras_only)},
            )
        if skipped:
            _log.warning(
                EtlEvent.SOURCE_CONFLICT_DEFERRED,
                extra={EtlKey.TABLE: table, EtlKey.COLUMNS: sorted(skipped)},
            )
        return to_serialize

    def serialize(self, fields: set[str]) -> None:
        """Serialize the selected non-null values in place, degrading failures to nulls."""
        if not fields:
            return
        for doc in self._batch:
            for name in fields:
                if name in doc and doc[name] is not None:
                    doc[name] = _safe_dumps(doc[name])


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
        self._planned_dtypes: dict[str, pl.DataType] = {}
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
        if dtypes != self._planned_dtypes:
            self._plan = _SchemaPlan.from_dtypes(dtypes)
            self._planned_dtypes = dict(dtypes)
        self._field_drift.observe(batch, self._table)
        field_types = BatchFieldTypes(
            batch,
            declared=self._plan.columns,
            string_fields=self._schema_str_fields,
            typed_scalars=self._plan.typed_scalars,
        )
        self._warn_str_coercion_once(field_types.complex_string_fields)
        to_serialize = field_types.resolve_conflicts(self._plan.dtype_decided, table=self._table)
        field_types.serialize(to_serialize)
        self._refused_values += self._plan.canonicalize(
            batch,
            self._table,
            declared_schema=declared_dtypes,
            serialized_fields=to_serialize,
        )
        return self._to_dataframe(batch, self._planned_dtypes)

    @property
    def refused_values(self) -> int:
        """Count values refused by this processor."""
        return self._refused_values

    def _warn_str_coercion_once(self, str_complex: set[str]) -> None:
        if self._str_coercion_warned or not str_complex:
            return
        _log.debug(
            EtlEvent.SOURCE_STRING_FIELDS_SERIALISED,
            extra={EtlKey.TABLE: self._table, EtlKey.COLUMNS: sorted(str_complex)},
        )
        self._str_coercion_warned = True

    def _to_dataframe(
        self, batch: list[dict[str, Any]], schema_overrides: dict[str, pl.DataType] | None
    ) -> pl.DataFrame:
        try:
            return pl.from_dicts(
                batch,
                schema_overrides=schema_overrides or None,
                strict=False,
                infer_schema_length=None,
            )
        except (pl.exceptions.ComputeError, pl.exceptions.SchemaError, TypeError):
            if batch:
                _log.warning(
                    EtlEvent.SOURCE_FRAME_BUILD_FELL_BACK,
                    extra={
                        EtlKey.TABLE: self._table,
                        EtlKey.SHAPE: _summarize_nested_shapes(batch[0]),
                    },
                )
            return _build_frame_fallback(batch, schema_overrides)


__all__ = [
    "DocumentReadSchema",
    "MongoBatchProcessor",
    "align_to_schema",
]
