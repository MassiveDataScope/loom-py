"""Core read artifact compiled from a ``BaseModel`` declaration.

:class:`CoreModel` is the read-only counterpart of the ORM-compiled SA class.
It is created automatically by :func:`~loom.stores.sqlalchemy.schema.compile_all`
and retrieved via :func:`~loom.stores.sqlalchemy.schema.get_compiled_core`.

Usage example::

    ProductCore = get_compiled_core(Product)

    stmt = ProductCore.select("default").where(ProductCore.price > 100)
    products = await ProductCore.fetch_all(session, stmt, profile="default")

Column expressions are available as instance attributes: ``ProductCore.id`` and
``ProductCore.name`` are SQLAlchemy column expressions.

The ORM class (``ProductSA``) is kept exclusively for writes and Alembic.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING, Any

from sqlalchemy import Column, ColumnElement, FromClause, Join, Select, Table, and_, select, tuple_
from sqlalchemy.engine import MappingResult

from loom.core.errors import UnknownKey
from loom.core.model.convert import to_struct
from loom.core.model.enums import Cardinality
from loom.core.projection.plan import ProjectionPlan, execute_projection_plan

if TYPE_CHECKING:
    from sqlalchemy.ext.asyncio import AsyncSession

_USELIST_CARDINALITIES = frozenset({Cardinality.ONE_TO_MANY, Cardinality.MANY_TO_MANY})


class _ForeignKeySide(StrEnum):
    OWNER = "owner"
    TARGET = "target"


@dataclass(frozen=True, slots=True)
class CoreRelationStep:
    """Join columns in owner-to-target order, through a secondary table when present."""

    attr: str
    cardinality: Cardinality
    owner_table: Table
    target_table: Table
    target_cols: tuple[Column[Any], ...]
    related_struct: type
    owner_pk_col: str
    join_columns: tuple[tuple[Column[Any], Column[Any]], ...]
    secondary_table: Table | None = None
    secondary_join_columns: tuple[tuple[Column[Any], Column[Any]], ...] = ()

    @property
    def uselist(self) -> bool:
        """Whether the relation returns a collection."""
        return self.cardinality in _USELIST_CARDINALITIES

    @property
    def foreign_key_table(self) -> Table:
        """Table that holds the foreign columns of the primary join."""
        if self.secondary_table is not None:
            return self.secondary_table
        return (
            self.owner_table
            if self._foreign_key_side is _ForeignKeySide.OWNER
            else self.target_table
        )

    @property
    def foreign_key_columns(self) -> tuple[Column[Any], ...]:
        """Foreign columns on the selected constraints for ORM relationship mapping."""
        if self._foreign_key_side is _ForeignKeySide.OWNER:
            return tuple(owner for owner, _ in self.join_columns)
        return tuple(target for _, target in self.join_columns)

    @property
    def _foreign_key_side(self) -> _ForeignKeySide:
        return (
            _ForeignKeySide.OWNER
            if self.cardinality is Cardinality.MANY_TO_ONE
            else _ForeignKeySide.TARGET
        )

    def owner_key(self, row: Any) -> tuple[Any, ...]:
        """Read the owner-side join key from a selected row."""
        return tuple(row[column.key] for column, _ in self.join_columns)

    def join_target(self, source: FromClause) -> Join:
        """Join the source to the target using the resolved secondary pairs."""
        return source.join(
            self.target_table,
            and_(*(link == target for link, target in self.secondary_join_columns)),
        )

    async def fetch(
        self, session: AsyncSession, owners: Sequence[Any]
    ) -> dict[tuple[Any, ...], Any]:
        """Load related rows keyed by the resolved join columns."""
        keys = {key for row in owners if None not in (key := self.owner_key(row))}
        if not keys:
            return {}

        stmt, row_keys = self._select_related()
        rows = await session.execute(stmt.where(self._target_predicate(keys)))
        return self._index_related(rows.mappings(), row_keys)

    def _select_related(self) -> tuple[Select[*tuple[Any, ...]], tuple[ColumnElement[Any], ...]]:
        remote_columns = tuple(remote for _, remote in self.join_columns)
        stmt = select(*self.target_cols)
        if self.secondary_table is None:
            return stmt, remote_columns

        labels = tuple(column.label(None) for column in remote_columns)
        return stmt.add_columns(*labels).select_from(self.join_target(self.secondary_table)), labels

    def _target_predicate(self, keys: set[tuple[Any, ...]]) -> ColumnElement[bool]:
        remote_columns = tuple(remote for _, remote in self.join_columns)
        if len(remote_columns) == 1:
            return remote_columns[0].in_({key[0] for key in keys})
        return tuple_(*remote_columns).in_(keys)

    def _index_related(
        self, rows: MappingResult, row_keys: tuple[ColumnElement[Any], ...]
    ) -> dict[tuple[Any, ...], Any]:
        if not self.uselist:
            return {
                tuple(row[column] for column in row_keys): self._build_related(row) for row in rows
            }
        grouped: dict[tuple[Any, ...], Any] = {}
        for row in rows:
            key = tuple(row[column] for column in row_keys)
            grouped.setdefault(key, []).append(self._build_related(row))
        return grouped

    def _build_related(self, row: Any) -> Any:
        return self.related_struct(**{col.key: row[col.key] for col in self.target_cols})


@dataclass(frozen=True, slots=True)
class CoreProfilePlan:
    """Compiled read plan for one profile — columns, relation steps, projections."""

    columns: tuple[Column, ...]  # type: ignore[type-arg]
    relation_steps: tuple[CoreRelationStep, ...]
    projection_plan: ProjectionPlan
    id_attr: str


class _CoreEntityAdapter:
    """Wraps a Core ``RowMapping`` plus pre-loaded relation data.

    ``__slots__`` keeps the adapter lean and guarantees relation data is read
    from the preloaded mapping rather than a mutable instance dictionary.
    """

    __slots__ = ("_row", "_relations")

    def __init__(self, row: Any, relations: dict[str, Any]) -> None:
        object.__setattr__(self, "_row", row)
        object.__setattr__(self, "_relations", relations)

    def __getattr__(self, name: str) -> Any:
        relations: dict[str, Any] = object.__getattribute__(self, "_relations")
        if name in relations:
            return relations[name]
        row: Any = object.__getattribute__(self, "_row")
        try:
            return row[name]
        except KeyError:
            raise AttributeError(name) from None


class CoreModel:
    """Compiled Core read artifact for a Struct model.

    Created by :func:`~loom.stores.sqlalchemy.schema.compile_all`.
    Column expressions are set as instance attributes at compile time:
    ``ProductCore.id`` and ``ProductCore.name`` are SQLAlchemy column
    expressions usable in WHERE clauses.

    Args:
        struct_cls: The source ``BaseModel`` Struct class.
        table: The compiled SA ``Table``.
        id_attr: Name of the primary-key field on ``struct_cls``.
        profiles: Mapping of profile name → :class:`CoreProfilePlan`.
    """

    def __init__(
        self,
        struct_cls: type,
        table: Table,
        id_attr: str,
        profiles: dict[str, CoreProfilePlan],
    ) -> None:
        self._struct_cls = struct_cls
        self._table = table
        self._id_attr = id_attr
        self._profiles = profiles

    def _get_plan(self, profile: str) -> CoreProfilePlan:
        plan = self._profiles.get(profile)
        if plan is None:
            raise UnknownKey(f"profile is not defined for {self._struct_cls.__name__}Core.")
        return plan

    def select(self, profile: str = "default") -> Select:  # type: ignore[type-arg]
        """Return a Core ``SELECT`` statement for the given profile's columns.

        Args:
            profile: Profile name. Defaults to ``"default"``.

        Returns:
            A SQLAlchemy ``Select`` targeting this model's table.
        """
        plan = self._get_plan(profile)
        return select(*plan.columns).select_from(self._table)

    async def fetch_one(
        self,
        session: AsyncSession,
        stmt: Select,  # type: ignore[type-arg]
        profile: str = "default",
    ) -> Any | None:
        """Execute ``stmt``, load relations, run projections, return Struct or ``None``.

        Args:
            session: Active async SQLAlchemy session.
            stmt: ``SELECT`` statement (typically from :meth:`select`).
            profile: Profile name. Defaults to ``"default"``.

        Returns:
            Assembled Struct instance or ``None`` if no row matched.
        """
        plan = self._get_plan(profile)
        result = await session.execute(stmt)
        row = result.mappings().first()
        if row is None:
            return None
        assembled = await self._assemble(session, [row], plan)
        return assembled[0] if assembled else None

    async def fetch_all(
        self,
        session: AsyncSession,
        stmt: Select,  # type: ignore[type-arg]
        profile: str = "default",
    ) -> list[Any]:
        """Execute ``stmt``, batch-load relations, run projections, return ``list[Struct]``.

        Relations declared in the profile are loaded one after another on
        ``session``, with at most one statement each.  Projection steps run
        after relation loading.

        Args:
            session: Active async SQLAlchemy session.
            stmt: ``SELECT`` statement (typically from :meth:`select`).
            profile: Profile name. Defaults to ``"default"``.

        Returns:
            List of assembled Struct instances (empty if no rows matched).
        """
        plan = self._get_plan(profile)
        result = await session.execute(stmt)
        rows = list(result.mappings())
        if not rows:
            return []
        return await self._assemble(session, rows, plan)

    async def fetch_all_with_total(
        self,
        session: AsyncSession,
        stmt: Select,  # type: ignore[type-arg]
        profile: str = "default",
        *,
        total_alias: str = "__loom_total_count",
    ) -> tuple[list[Any], int]:
        """Execute a paged statement that includes a window total-count column.

        The statement must include a labeled column matching ``total_alias``
        (for example ``func.count().over().label("__loom_total_count")``).
        Returns assembled entities plus the total count extracted from the first row.
        """
        plan = self._get_plan(profile)
        result = await session.execute(stmt)
        rows = list(result.mappings())
        if not rows:
            return [], 0

        total_count = int(rows[0][total_alias] or 0)
        stripped_rows = [{k: value for k, value in row.items() if k != total_alias} for row in rows]
        return await self._assemble(session, stripped_rows, plan), total_count

    async def _assemble(
        self,
        session: AsyncSession,
        rows: list[Any],
        plan: CoreProfilePlan,
    ) -> list[Any]:
        relation_data = {step.attr: await step.fetch(session, rows) for step in plan.relation_steps}
        row_relations = [
            {
                step.attr: relation_data[step.attr].get(
                    step.owner_key(row), [] if step.uselist else None
                )
                for step in plan.relation_steps
            }
            for row in rows
        ]
        adapters = [
            _CoreEntityAdapter(row, relations)
            for row, relations in zip(rows, row_relations, strict=True)
        ]
        projection_values = await execute_projection_plan(
            plan.projection_plan,
            objs=adapters,
            id_attr=plan.id_attr,
            backend_context=session,
        )
        return [
            to_struct(
                self._struct_cls, {**dict(row), **relations, **projection_values.get(index, {})}
            )
            for index, (row, relations) in enumerate(zip(rows, row_relations, strict=True))
        ]
