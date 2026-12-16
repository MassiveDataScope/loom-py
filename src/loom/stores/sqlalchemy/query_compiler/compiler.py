"""QuerySpecCompiler — orchestrates filter, ordering, and pagination compilation."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from typing import Any, cast

from sqlalchemy import and_, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql.expression import ClauseElement

from loom.core.errors import InvalidValue
from loom.core.stores.repository.cursor import Cursor, CursorCodec, require_cursor_sort
from loom.core.stores.repository.query import (
    CursorResult,
    FilterGroup,
    FilterOp,
    FilterSpec,
    PaginationMode,
    QuerySpec,
    SortSpec,
)
from loom.stores.sqlalchemy.query_compiler.cursor import _column_value, _read_path
from loom.stores.sqlalchemy.query_compiler.errors import UnsafeFilterError
from loom.stores.sqlalchemy.query_compiler.paths import resolve_column
from loom.stores.sqlalchemy.query_compiler.subquery import compile_exists, compile_not_exists
from loom.stores.sqlalchemy.values import to_comparison_value

_SIMPLE_OPS: dict[FilterOp, Callable[[Any, Any], Any]] = {
    FilterOp.EQ: lambda col, value: col == value,
    FilterOp.NE: lambda col, value: col != value,
    FilterOp.GT: lambda col, value: col > value,
    FilterOp.GTE: lambda col, value: col >= value,
    FilterOp.LT: lambda col, value: col < value,
    FilterOp.LTE: lambda col, value: col <= value,
    FilterOp.IN: lambda col, value: col.in_(value),
    FilterOp.LIKE: lambda col, value: col.like(value),
    FilterOp.ILIKE: lambda col, value: col.ilike(value),
    FilterOp.IS_NULL: lambda col, _value: col.is_(None),
}


class QuerySpecCompiler:
    """Compiles a :class:`~loom.core.stores.repository.query.QuerySpec` into
    SQLAlchemy statements and executes them.

    Designed to be instantiated once per repository mixin call — it holds
    no mutable state across invocations.

    Args:
        sa_model: SQLAlchemy mapped model class for the target entity.
        id_column: Primary-key column attribute, or the tuple of a composite
            key's column attributes in key order; appended to every ordering
            as the tie-breaker.
        allowed_fields: Permitted filter field names.  Empty frozenset
            allows all fields.
        backend: Backend name stamped on and required from cursor tokens.
        model: Model the query reads: its qualified name is reported in query
            errors, and its module and qualified name are bound into cursor
            tokens. A string is used as both.
        cursor_codec: Codec that issues and verifies cursor tokens; a
            disabled codec refuses a cursor page.
        scope: Caller scope cursor tokens are bound to; ``""`` deliberately
            binds them to no scope.
        columns: Annotation of each column a cursor may sort by, by name,
            the primary key included; a decoded cursor value must have its
            column's type.

    Example::

        compiler = QuerySpecCompiler(
            ProductSA,
            ProductSA.id,
            frozenset(),
            backend="sqlalchemy",
            model=Product,
            cursor_codec=codec,
            scope="",
            columns=scalar_column_annotations(Product),
        )
        result = await compiler.execute(session, query, profile_options)
    """

    def __init__(
        self,
        sa_model: type[Any],
        id_column: Any,
        allowed_fields: frozenset[str],
        *,
        backend: str,
        model: type[Any] | str,
        cursor_codec: CursorCodec,
        scope: str,
        columns: Mapping[str, Any],
    ) -> None:
        self._sa_model = sa_model
        self._id_columns: tuple[Any, ...] = (
            id_column if isinstance(id_column, tuple) else (id_column,)
        )
        self._allowed_fields = allowed_fields
        self._backend = backend
        self._model = model
        self._cursor_codec = cursor_codec
        self._scope = scope
        self._columns = columns

    def compile_filter(self, group: FilterGroup) -> Any:
        """Compile a filter group into a SQLAlchemy boolean clause.

        Args:
            group: Flat AND/OR group of field conditions.

        Returns:
            SQLAlchemy clause element honouring ``allowed_fields``.

        Raises:
            UnsafeFilterError: If a field is not in ``allowed_fields``.
            FilterPathError: If a field path cannot be resolved.
        """
        return self._compile_filter_group(group)

    def compile_sort(self, sort: tuple[SortSpec, ...]) -> list[Any]:
        """Compile sort directives into SQLAlchemy ORDER BY clauses.

        Args:
            sort: Ordered sort directives.

        Returns:
            Column expressions with direction applied; the tie-breaker is
            not appended here.

        Raises:
            FilterPathError: If a sort field cannot be resolved.
        """
        return self._compile_order_by(sort)

    def _compile_filter_group(self, group: FilterGroup) -> Any:
        """Compile a :class:`FilterGroup` into a SQLAlchemy boolean clause.

        Args:
            group: Filter group to compile.

        Returns:
            A SQLAlchemy clause element (``and_`` or ``or_``).

        Raises:
            UnsafeFilterError: If a field is not in ``allowed_fields``.
            FilterPathError: If a field path cannot be resolved.
            BoundaryValidationError: ``query_validation``, for a ``time`` whose
                offset the compared column cannot take.
        """
        clauses = [self._compile_spec(spec) for spec in group.filters]
        if group.op == "OR":
            return or_(*clauses)
        return and_(*clauses)

    def _compile_spec(self, spec: FilterSpec) -> Any:
        root_field = spec.field.split(".")[0]
        if self._allowed_fields and root_field not in self._allowed_fields:
            raise UnsafeFilterError(root_field)

        if spec.op == FilterOp.EXISTS:
            return compile_exists(self._sa_model, spec.field)
        if spec.op == FilterOp.NOT_EXISTS:
            return compile_not_exists(self._sa_model, spec.field)

        col = resolve_column(self._sa_model, spec.field)
        return self._apply_op(col, spec.op, spec.value)

    @staticmethod
    def _apply_op(col: Any, op: FilterOp, value: Any) -> Any:
        """Apply *op*, converting *value* as the repository converts a value it writes.

        A ``time`` whose offset the column cannot take is refused, as
        :func:`to_comparison_value` refuses it. A SQLAlchemy expression, and an
        ``IN`` value that is a string or not iterable, reach SQLAlchemy as they
        are.

        Raises:
            InvalidValue: If *op* is not a supported operator.
            BoundaryValidationError: ``query_validation``, for a refused ``time``.
        """
        handler = _SIMPLE_OPS.get(op)
        if handler is None:
            raise InvalidValue("op is not a supported FilterOp")
        if isinstance(value, ClauseElement):
            return handler(col, value)
        if op is not FilterOp.IN:
            return handler(col, to_comparison_value(col, value))
        if isinstance(value, str | bytes) or not isinstance(value, Iterable):
            return handler(col, value)
        return handler(col, [to_comparison_value(col, item) for item in value])

    def _compile_order_by(self, sort: tuple[SortSpec, ...]) -> list[Any]:
        """Compile a sequence of :class:`SortSpec` into SQLAlchemy ORDER BY clauses.

        Args:
            sort: Ordered sort directives.

        Returns:
            List of SQLAlchemy column expressions with direction applied.
            Empty list when ``sort`` is empty.

        Raises:
            FilterPathError: If a field path cannot be resolved.
        """
        result: list[Any] = []
        for spec in sort:
            col = resolve_column(self._sa_model, spec.field)
            result.append(col.desc() if spec.direction == "DESC" else col.asc())
        return result

    def _compile_cursor_predicate(self, cursor: Cursor, sort: tuple[SortSpec, ...]) -> Any:
        """Build a WHERE predicate that positions the query after ``cursor``.

        The predicate is the row-value comparison expanded as an OR of ANDs,
        which every dialect (including sqlite) accepts:
        ``k1 > v1 OR (k1 = v1 AND k2 < v2) OR (... AND id > vid)``, with one
        ascending term per primary-key column. A cursor datetime is always aware;
        against a ``timezone=False`` column it is compared as naive UTC.

        Args:
            cursor: Decoded cursor whose keys match ``sort`` one to one and whose
                tie-breaker holds one value per column of the primary key.
            sort: Sort directives the page is ordered by.

        Returns:
            SQLAlchemy boolean expression.

        Raises:
            FilterPathError: If a sort field cannot be resolved.
            BoundaryValidationError: ``query_validation``, for a ``time`` key whose
                offset its column cannot take.
        """
        id_columns = self._id_columns
        ties = (
            cast(tuple[object, ...], cursor.tie_breaker)
            if len(id_columns) > 1
            else (cursor.tie_breaker,)
        )
        columns = [resolve_column(self._sa_model, spec.field) for spec in sort] + list(id_columns)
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

    def compile_offset(self, query: QuerySpec, *, base_stmt: Any | None = None) -> Any:
        """Compile offset pagination statement."""
        sa_model = self._sa_model
        stmt = base_stmt if base_stmt is not None else select(sa_model)

        if query.filters:
            stmt = stmt.where(self._compile_filter_group(query.filters))

        order_clauses = self._compile_order_by(query.sort)
        stmt = stmt.order_by(*order_clauses, *self._id_columns)

        offset = (query.page - 1) * query.limit
        stmt = stmt.offset(offset).limit(query.limit)

        return stmt

    def compile_count(self, query: QuerySpec) -> Any:
        """Compile a ``SELECT count(*)`` over the rows ``query.filters`` selects."""
        sa_model = self._sa_model
        stmt = select(func.count()).select_from(sa_model)
        if query.filters:
            stmt = stmt.where(self._compile_filter_group(query.filters))
        return stmt

    def compile_cursor(self, query: QuerySpec, *, base_stmt: Any | None = None) -> Any:
        """Compile the cursor pagination statement (N+1 applied).

        Rows are ordered by every sort key with every primary-key column
        appended as the tie-breaker, so the keyset predicate is total.

        Raises:
            UnsupportedQuery: If cursor pagination is not enabled, a sort field
                or key column is not a non-null
                column a cursor carries, or ``query.cursor`` (an empty one
                included) is malformed or forged, was issued for another
                binding or backend, or does not match ``query.sort`` or the
                primary key in number or type of values.
        """
        self._cursor_codec.require_enabled()
        primary_key = [column.key for column in self._id_columns]
        require_cursor_sort(
            query,
            backend=self._backend,
            model=self._model,
            columns=self._columns,
            primary_key=primary_key,
        )
        sa_model = self._sa_model
        stmt = base_stmt if base_stmt is not None else select(sa_model)

        if query.filters:
            stmt = stmt.where(self._compile_filter_group(query.filters))

        if query.cursor is not None:
            cursor = self._cursor_codec.decode(
                query.cursor,
                backend=self._backend,
                model=self._model,
                query=query,
                scope=self._scope,
                columns=self._columns,
                primary_key=primary_key,
            )
            stmt = stmt.where(self._compile_cursor_predicate(cursor, query.sort))

        order_clauses = self._compile_order_by(query.sort)
        stmt = stmt.order_by(*order_clauses, *self._id_columns)
        return stmt.limit(query.limit + 1)

    def paginate_cursor(self, items: list[Any], query: QuerySpec) -> CursorResult[Any]:
        """Turn a probe of ``limit + 1`` rows into a cursor page."""
        return CursorResult.from_probe(
            items,
            query.limit,
            item_of=lambda row: row,
            position_of=lambda item: self._token_for(item, query),
        )

    def _token_for(self, row: Any, query: QuerySpec) -> str:
        """The cursor token for the page after ``row``.

        Sort keys are the dotted fields of ``query.sort``. The tie-breaker is
        each primary-key attribute in key order: one value stays a scalar,
        and more than one becomes a tuple.
        """
        keys = tuple(_read_path(row, spec.field) for spec in query.sort)
        ties = tuple(getattr(row, column.key) for column in self._id_columns)
        tie_breaker = ties[0] if len(ties) == 1 else ties
        position = Cursor(backend=self._backend, keys=keys, tie_breaker=tie_breaker)
        return self._cursor_codec.encode(
            position, model=self._model, query=query, scope=self._scope
        )

    async def execute(
        self,
        session: AsyncSession,
        query: QuerySpec,
        profile_options: list[Any],
    ) -> tuple[list[Any], int | None, str | None, bool]:
        """Execute the query and return raw results for the mixin to convert.

        Args:
            session: Active async SQLAlchemy session.
            query: Structured query specification.
            profile_options: SQLAlchemy loader options for the active profile.

        Returns:
            Tuple of ``(orm_objects, total_count, next_cursor, has_next)``.
            ``total_count`` is ``None`` for cursor mode.
            ``next_cursor`` is ``None`` for offset mode.
        """
        if query.pagination == PaginationMode.CURSOR:
            return await self._execute_cursor(session, query, profile_options)
        return await self._execute_offset(session, query, profile_options)

    async def _execute_offset(
        self,
        session: AsyncSession,
        query: QuerySpec,
        profile_options: list[Any],
    ) -> tuple[list[Any], int, None, bool]:
        stmt = self.compile_offset(query).add_columns(
            func.count().over().label("__loom_total_count")
        )
        if profile_options:
            stmt = stmt.options(*profile_options)

        result = await session.execute(stmt)
        rows = list(result.mappings().all())
        total_count = int(rows[0]["__loom_total_count"] or 0) if rows else 0
        items = [row[self._sa_model] for row in rows]
        offset = (query.page - 1) * query.limit
        has_next = (offset + len(items)) < total_count

        return items, total_count, None, has_next

    async def _execute_cursor(
        self,
        session: AsyncSession,
        query: QuerySpec,
        profile_options: list[Any],
    ) -> tuple[list[Any], None, str | None, bool]:
        stmt = self.compile_cursor(query)
        if profile_options:
            stmt = stmt.options(*profile_options)

        result = await session.execute(stmt)
        raw_items: list[Any] = list(result.scalars().all())

        page = self.paginate_cursor(raw_items, query)
        return list(page.items), None, page.next_cursor, page.has_next
