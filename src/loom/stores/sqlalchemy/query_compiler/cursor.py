"""Keyset predicate compilation and one-row cursor positions for SQLAlchemy.

Positions follow :mod:`loom.core.stores.repository.cursor`: every sort key plus
the primary key as the final tie-breaker.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any, cast

from sqlalchemy import and_, or_

from loom.core.stores.repository.cursor import Cursor
from loom.core.stores.repository.query import SortSpec
from loom.stores.sqlalchemy.query_compiler.paths import resolve_column
from loom.stores.sqlalchemy.values import to_comparison_value


def compile_cursor_predicate(
    sa_model: type[Any],
    cursor: Cursor,
    sort: tuple[SortSpec, ...],
    id_columns: Sequence[Any],
) -> Any:
    """Build a WHERE predicate that positions the query after ``cursor``.

    The predicate is the row-value comparison expanded as an OR of ANDs,
    which every dialect (including sqlite) accepts:
    ``k1 > v1 OR (k1 = v1 AND k2 < v2) OR (... AND id > vid)``, with one
    ascending term per primary-key column. A cursor datetime is always aware;
    against a ``timezone=False`` column it is compared as naive UTC.

    Args:
        sa_model: Root SQLAlchemy mapped model class.
        cursor: Decoded cursor whose keys match ``sort`` one to one and whose
            tie-breaker holds one value per column of ``id_columns``.
        sort: Sort directives the page is ordered by.
        id_columns: Primary-key columns, in key order, used as the ascending
            tie-breaker.

    Returns:
        SQLAlchemy boolean expression.

    Raises:
        FilterPathError: If a sort field cannot be resolved.
        BoundaryValidationError: ``query_validation``, for a ``time`` key whose
            offset its column cannot take.
    """
    ties = (
        cast(tuple[object, ...], cursor.tie_breaker)
        if len(id_columns) > 1
        else (cursor.tie_breaker,)
    )
    columns = [resolve_column(sa_model, spec.field) for spec in sort] + list(id_columns)
    directions = [spec.direction for spec in sort] + ["ASC"] * len(id_columns)
    values = [
        _column_value(column, value)
        for column, value in zip(columns, [*cursor.keys, *ties], strict=True)
    ]
    branches: list[Any] = []
    for index, (column, direction, value) in enumerate(
        zip(columns, directions, values, strict=True)
    ):
        step = column > value if direction == "ASC" else column < value
        equal_prefix = [columns[j] == values[j] for j in range(index)]
        branches.append(and_(*equal_prefix, step))
    return or_(*branches)


def cursor_position(
    row: Any,
    sort: tuple[SortSpec, ...],
    id_attributes: Sequence[str],
    backend: str,
) -> Cursor:
    """The cursor position of one row.

    Sort keys are the dotted fields of ``sort``, and ``backend`` is stamped
    on the position. The tie-breaker is the values of ``id_attributes`` in
    key order: one value stays a scalar, and more than one becomes a tuple.
    """
    keys = tuple(_read_path(row, spec.field) for spec in sort)
    ties = tuple(getattr(row, name) for name in id_attributes)
    tie_breaker = ties[0] if len(ties) == 1 else ties
    return Cursor(backend=backend, keys=keys, tie_breaker=tie_breaker)


def _column_value(column: Any, value: object) -> object:
    """``value`` as ``column`` is compared: naive UTC for a datetime against a
    ``timezone=False`` column, otherwise as a filter value is
    (:func:`~loom.stores.sqlalchemy.values.to_comparison_value`).

    Raises:
        BoundaryValidationError: ``query_validation``, for a ``time`` whose
            offset the column cannot take.
    """
    if isinstance(value, datetime) and getattr(column.type, "timezone", True) is False:
        return value.astimezone(UTC).replace(tzinfo=None)
    return to_comparison_value(column, value)


def _read_path(obj: Any, path: str) -> Any:
    value = obj
    for segment in path.split("."):
        value = getattr(value, segment)
    return value
