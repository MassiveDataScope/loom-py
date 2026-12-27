"""Casts between Polars dtypes: ISO 8601 text as dates, struct fields by name."""

from __future__ import annotations

from typing import Any, Final

import polars as pl
from polars.datatypes import DataTypeClass

from loom.etl.schema import TimeUnit

_ISO_DATE: Final = "%Y-%m-%d"
_ISO_DATETIME: Final = "%Y-%m-%dT%H:%M:%S%.f"
_UTC_OFFSET: Final = r" *(?:[Zz]|[+-]\d{2}(?::?\d{2})?)"
_ENDS_IN_UTC_OFFSET: Final = r"\d *[+-]\d{2}:?\d{2}$"
_WITHOUT_SECONDS: Final = rf"^([^T]+T\d{{2}}:\d{{2}})({_UTC_OFFSET})?$"


def cast_expr(
    expr: pl.Expr,
    source: pl.DataType | DataTypeClass,
    target: pl.DataType | DataTypeClass,
    *,
    strict: bool = True,
) -> pl.Expr:
    """Cast *expr* from *source* to *target*, at any depth of a struct, list or array.

    Polars casts no text to a date or a datetime. Here ISO 8601 text is read as one:
    ``2024-01-31`` as a date and ``2024-01-31T10:00[:00[.123]]`` as a datetime. Text for
    a datetime with a time zone must carry its UTC offset; one without a time zone keeps
    the time as written and drops the offset.

    The fields of a struct are matched by name: a field *source* lacks is null, and one
    *target* lacks is dropped.

    Args:
        expr: The values to cast.
        source: The dtype of *expr*.
        target: The dtype to cast to.
        strict: Whether a value that does not fit raises when the frame is consumed;
            otherwise it becomes null.
    """
    if not _is_beyond_polars(source, target):
        return expr.cast(target, strict=strict)
    if isinstance(source, pl.Struct) and isinstance(target, pl.Struct):
        return _cast_struct(expr, source, target, strict=strict)
    if isinstance(source, pl.List | pl.Array) and isinstance(target, pl.List | pl.Array):
        items = expr.arr.to_list() if isinstance(source, pl.Array) else expr
        cast = cast_expr(pl.element(), source.inner, target.inner, strict=strict)
        return items.list.eval(cast).cast(target, strict=strict)
    if target == pl.Date:
        return expr.str.strptime(pl.Date, _ISO_DATE, strict=strict)
    return _parse_datetime(expr, target, strict=strict)


def _is_beyond_polars(
    source: pl.DataType | DataTypeClass, target: pl.DataType | DataTypeClass
) -> bool:
    if isinstance(source, pl.Struct) and isinstance(target, pl.Struct):
        fields, wanted = source.to_schema(), target.to_schema()
        return list(fields) != list(wanted) or any(
            _is_beyond_polars(fields[name], wanted[name]) for name in fields
        )
    if isinstance(source, pl.List | pl.Array) and isinstance(target, pl.List | pl.Array):
        return _is_beyond_polars(source.inner, target.inner)
    return source == pl.String and target in (pl.Date, pl.Datetime)


def _cast_struct(expr: pl.Expr, source: pl.Struct, target: pl.Struct, *, strict: bool) -> pl.Expr:
    present = source.to_schema()
    shared = [
        cast_expr(pl.field(name), present[name], dtype, strict=strict)
        for name, dtype in target.to_schema().items()
        if name in present
    ]
    typed = expr.struct.with_fields(shared) if shared else expr
    return typed.cast(target, strict=False)


def _parse_datetime(expr: pl.Expr, target: Any, *, strict: bool) -> pl.Expr:
    text = expr.str.replace(_WITHOUT_SECONDS, "${1}:00${2}")
    unit: TimeUnit = getattr(target, "time_unit", None) or "us"
    zone = getattr(target, "time_zone", None)
    if zone is None:
        local = text.str.replace(f"{_UTC_OFFSET}$", "")
        return _strptime(local, _ISO_DATETIME, pl.Datetime(unit), strict=strict)
    # Polars reads "%z" loosely, "+02::00" too.
    offset = text.str.replace(" *[Zz]$", "+00:00")
    well_formed = _refuse_unless(offset.str.contains(_ENDS_IN_UTC_OFFSET), offset)
    instant = _strptime(well_formed, f"{_ISO_DATETIME}%z", pl.Datetime(unit, "UTC"), strict=strict)
    return instant.dt.convert_time_zone(zone)


def _strptime(text: pl.Expr, pattern: str, dtype: pl.Datetime, *, strict: bool) -> pl.Expr:
    if dtype.time_unit != "ns":
        return text.str.strptime(dtype, pattern, strict=strict)
    # Polars wraps an instant nanoseconds cannot hold into another year instead of refusing it.
    nanos = text.str.strptime(dtype, pattern, strict=False)
    micros = text.str.strptime(pl.Datetime("us", dtype.time_zone), pattern, strict=False)
    in_range = nanos.dt.cast_time_unit("us").eq_missing(micros)
    return _refuse_unless(in_range, text).str.strptime(dtype, pattern, strict=strict)


def _refuse_unless(accepted: pl.Expr, text: pl.Expr) -> pl.Expr:
    """*text* where *accepted*; elsewhere text no format matches, so that parsing refuses it."""
    return pl.when(accepted).then(text).otherwise(pl.concat_str(text, pl.lit(" is not accepted")))


__all__ = ["cast_expr"]
