"""SQL-path projection loaders.

The descriptor registry and its factory table are internal to Loom. An
application supplies its own loader object instead, which both paths pass
through untouched.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable, Sequence
from typing import Any, Protocol

from sqlalchemy import ColumnElement, Select, Table, and_, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from loom.core.errors import InternalError
from loom.core.projection.loaders import (
    CountLoader,
    ExistsLoader,
    JoinFieldsLoader,
    is_projection_descriptor,
)
from loom.stores.sqlalchemy.core_model import CoreRelationStep


class ProjectionLoader(Protocol):
    """Protocol for batch-loading derived field values for a set of parent entities."""

    async def load_many(
        self, session: AsyncSession, parent_ids: Sequence[object]
    ) -> dict[object, Any]:
        """Load derived values for the given parent ids.

        Args:
            session: Active SQLAlchemy async session.
            parent_ids: Primary keys of the parent entities.

        Returns:
            Mapping from parent id to the computed value.
        """
        ...


class SqlProjection:
    """Select target rows through the compiled relation, keyed by owner identity."""

    __slots__ = ("_step",)

    def __init__(self, step: CoreRelationStep) -> None:
        self._step = step

    def build_loader(self, loader: Any) -> Any:
        """Build a SQL loader for a registered descriptor and pass custom loaders through."""
        for klass in type(loader).__mro__:
            factory = _SQL_LOADER_FACTORIES.get(klass)
            if factory is not None:
                return factory(loader, self)
        if is_projection_descriptor(loader):
            raise InternalError(
                f"Projection descriptor {type(loader).__name__} has no SQL-path loader "
                "factory registered; add one to _SQL_LOADER_FACTORIES in "
                "loom.stores.sqlalchemy.loaders."
            )
        return loader

    @property
    def target_table(self) -> Table:
        """The target supplying the projected fields."""
        return self._step.target_table

    def select(
        self, parent_ids: Sequence[object], *values: ColumnElement[Any]
    ) -> Select[*tuple[Any, ...]]:
        """Filter the resolved join by owner identity and return the selected values."""
        step = self._step
        owner = step.join_columns[0][0].table.alias()
        owner_id = owner.c[step.owner_pk_col]
        destination = (
            step.secondary_table if step.secondary_table is not None else step.target_table
        )
        joined = owner.join(
            destination,
            and_(*(owner.c[local.key] == remote for local, remote in step.join_columns)),
        )
        if step.secondary_table is not None:
            joined = step.join_target(joined)
        return select(owner_id, *values).select_from(joined).where(owner_id.in_(parent_ids))


class _SqlCountLoader:
    """SQL loader that counts related rows per parent id."""

    __slots__ = ("_projection",)

    def __init__(self, projection: SqlProjection) -> None:
        self._projection = projection

    async def load_many(
        self, session: AsyncSession, parent_ids: Sequence[object]
    ) -> dict[object, int]:
        if not parent_ids:
            return {}
        stmt = self._projection.select(parent_ids, func.count().label("count"))
        stmt = stmt.group_by(stmt.selected_columns[0])
        rows = await session.execute(stmt)
        return {row[0]: int(row[1]) for row in rows.all()}


class _SqlExistsLoader:
    """SQL loader that checks existence of related rows per parent id."""

    __slots__ = ("_projection",)

    def __init__(self, projection: SqlProjection) -> None:
        self._projection = projection

    async def load_many(
        self, session: AsyncSession, parent_ids: Sequence[object]
    ) -> dict[object, bool]:
        if not parent_ids:
            return {}
        rows = await session.execute(self._projection.select(parent_ids).distinct())
        return {row[0]: True for row in rows.all()}


class _SqlJoinFieldsLoader:
    """SQL loader that fetches selected columns from a related table, grouped by parent."""

    __slots__ = ("_projection", "_value_columns")

    def __init__(self, projection: SqlProjection, value_columns: tuple[str, ...]) -> None:
        self._projection = projection
        self._value_columns = value_columns

    async def load_many(
        self, session: AsyncSession, parent_ids: Sequence[object]
    ) -> dict[object, list[dict[str, Any]]]:
        if not parent_ids:
            return {}
        selected = [self._projection.target_table.c[col] for col in self._value_columns]
        rows = await session.execute(self._projection.select(parent_ids, *selected))
        grouped: dict[object, list[dict[str, Any]]] = defaultdict(list)
        for row in rows.all():
            parent_id = row[0]
            payload = {name: row[i + 1] for i, name in enumerate(self._value_columns)}
            grouped[parent_id].append(payload)
        return dict(grouped)


_SqlLoaderFactory = Callable[[Any, SqlProjection], Any]

_SQL_LOADER_FACTORIES: dict[type, _SqlLoaderFactory] = {
    CountLoader: lambda _descriptor, projection: _SqlCountLoader(projection),
    ExistsLoader: lambda _descriptor, projection: _SqlExistsLoader(projection),
    JoinFieldsLoader: lambda descriptor, projection: _SqlJoinFieldsLoader(
        projection, descriptor.value_columns
    ),
}
"""SQL-path counterpart of every projection descriptor."""
