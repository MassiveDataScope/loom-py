from __future__ import annotations

from abc import abstractmethod
from collections.abc import Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from itertools import groupby
from typing import TYPE_CHECKING, Any, ClassVar, Generic, cast
from uuid import uuid4

import msgspec
from sqlalchemy import and_, exists, func, insert, inspect, null, select, tuple_
from sqlalchemy import update as sa_update
from sqlalchemy.dialects import postgresql, sqlite
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from loom.core.errors import InvalidUse, UnknownKey, UnsupportedQuery
from loom.core.model.convert import to_column_value, to_struct
from loom.core.model.enums import StoreFill
from loom.core.model.introspection import ModelDeclaration
from loom.core.model.keys import PrimaryKey
from loom.core.stores.repository import (
    CursorCodec,
    CursorResult,
    FilterParams,
    IdT,
    OnConflict,
    OutputT,
    PageParams,
    PageResult,
    PaginationMode,
    QuerySpec,
)
from loom.core.stores.repository.mutation import MutationEvent
from loom.core.stores.repository.record import RecordWrites
from loom.stores.sqlalchemy.integrity import IntegrityViolation
from loom.stores.sqlalchemy.query_compiler.compiler import QuerySpecCompiler
from loom.stores.sqlalchemy.rls.provider import SCOPE_PREFIX
from loom.stores.sqlalchemy.schema import get_compiled, get_compiled_core
from loom.stores.sqlalchemy.transactional import record_mutation
from loom.stores.sqlalchemy.values import (
    to_comparison_value,
)

if TYPE_CHECKING:
    from loom.stores.sqlalchemy.session_manager import SessionManager

_SENTINEL = object()
_TOTAL_COUNT_ALIAS = "__loom_total_count"
_UPDATE_FILLS = {StoreFill.NOW: func.now}


class SQLAlchemyContextMixin(Generic[OutputT, IdT]):
    """Shared context and helper methods for all SQLAlchemy repository mixins."""

    backend_name: ClassVar[str]
    model: type[Any]
    session_manager: SessionManager
    cursor_codec: CursorCodec
    _writes: RecordWrites
    _sa_model: type[Any] | None = None
    _primary_key: PrimaryKey
    _table_name: str
    _column_field_names: frozenset[str] | None = None
    _json_column_names: frozenset[str] = frozenset()
    _cursor_columns: Mapping[str, Any]
    _output_column_keys: tuple[str, ...] | None = None
    _all_sa_column_keys: tuple[str, ...] | None = None
    _output_sa_columns: tuple[Any, ...] | None = None
    _core_model: Any | None = None
    _relations_cache: dict[str, Any] | None = None

    def _init_struct_model(self) -> None:
        """Resolve SA model and metadata from a Struct-based model definition."""
        metadata = self.session_manager.metadata
        sa = get_compiled(self.model, metadata=metadata)
        if sa is None:
            raise InvalidUse(
                f"Model {self.model.__name__} has not been compiled. "
                f"Call compile_model() or compile_all() before creating a repository."
            )
        self._writes = RecordWrites(
            self.model,
            {StoreFill.UUID4: uuid4},
            destination_fills=frozenset({StoreFill.GENERATED_ID, StoreFill.NOW}),
        )
        self._sa_model = sa
        schema = self._writes.schema
        declaration = ModelDeclaration(self.model)
        self._primary_key = schema.primary_key
        self._table_name = declaration.table_name
        column_fields = schema.columns
        column_field_names = frozenset(column_fields.keys())
        self._column_field_names = column_field_names
        self._json_column_names = frozenset(
            name for name, info in column_fields.items() if info.is_json
        )
        self._cursor_columns = declaration.scalar_column_annotations()
        self._relations_cache = declaration.relations
        self._core_model = get_compiled_core(self.model, metadata=metadata)
        if self._core_model is None:
            raise InvalidUse(
                f"Model {self.model.__name__} core read artifact was not compiled. "
                "Call compile_all() before creating a repository."
            )

        sa_mapper: Any = inspect(sa).mapper
        self._output_column_keys = tuple(
            col.key for col in sa_mapper.column_attrs if col.key in column_field_names
        )
        self._all_sa_column_keys = tuple(col.key for col in sa_mapper.column_attrs)
        self._output_sa_columns = tuple(getattr(sa, key) for key in self._output_column_keys)

    @property
    def _effective_sa_model(self) -> type[Any]:
        if self._sa_model is not None:
            return self._sa_model
        return self.model

    @property
    def _effective_core_model(self) -> Any:
        if self._core_model is not None:
            return self._core_model
        raise InvalidUse("Core model metadata is not initialized")

    def create_object(self, data: msgspec.Struct | Mapping[str, Any]) -> Any:
        """Build an ORM instance from a named struct or mapping without persisting it.

        Raises:
            InvalidUse: If the input contains an unknown or read-only field.
            InvalidValue: If the input is invalid for creation.
        """
        write = self._writes.creation(data)
        return self._effective_sa_model(**self._encode_columns(self._writes.materialize(write)))

    @property
    def entity_name(self) -> str:
        """Return normalized entity name for mutation tracking."""
        return self._table_name

    def _id_columns(self) -> tuple[Any, ...]:
        sa_model = self._effective_sa_model
        return tuple(getattr(sa_model, name) for name in self._primary_key.names)

    def _id_values(self, obj_id: Any) -> tuple[Any, ...]:
        """Return the primary-key values *obj_id* names, one per key column.

        Raises:
            ValueError: If the key is composite and *obj_id* is not a tuple of
                one value per key column.
        """
        return self._primary_key.values_of(obj_id)

    def _id_clause(self, obj_id: Any) -> Any:
        """Return the WHERE clause matching the row whose primary key is *obj_id*."""
        pairs = zip(self._id_columns(), self._id_values(obj_id), strict=True)
        return and_(*(column == value for column, value in pairs))

    def _key_of(self, obj: Any) -> Any:
        """Return the primary key of *obj* in the form :meth:`_id_values` accepts."""
        return self._primary_key.id_of(obj)

    def _encode_columns(self, values: Mapping[str, Any]) -> dict[str, Any]:
        """Encode decided values in the form their SQL types bind."""
        return {
            name: null()
            if value is None
            else to_column_value(value, json=name in self._json_column_names)
            for name, value in values.items()
        }

    def _column_for_field(self, field: str) -> Any:
        """Resolve a model column attribute by field name.

        Raises:
            UnknownKey: If ``field`` is not a mapped column of the SQLAlchemy
                model.
        """
        sa_model = self._effective_sa_model
        if field not in inspect(sa_model).column_attrs:
            raise UnknownKey(f"field is not a mapped column of model '{self.model.__name__}'")
        return getattr(sa_model, field)

    def _apply_offset_page_filters(
        self,
        items_stmt: Any,
        filter_params: FilterParams | None,
    ) -> Any:
        """Apply page-mode filters to an offset items statement."""
        if not filter_params or not filter_params.filters:
            return items_stmt
        return items_stmt.filter_by(
            **{
                name: to_comparison_value(self._column_for_field(name), value)
                for name, value in filter_params.filters.items()
            }
        )

    def _to_output(
        self,
        obj: Any,
        profile: str = "default",
        projection_values: dict[str, Any] | None = None,
    ) -> Any:
        """Convert an SA ORM object to the Struct model."""
        output_keys = self._output_column_keys
        if output_keys is not None:
            kwargs: dict[str, Any] = {key: getattr(obj, key) for key in output_keys}
        else:
            mapper = inspect(obj).mapper
            column_names = self._column_field_names or frozenset()
            kwargs = {
                col.key: getattr(obj, col.key)
                for col in mapper.column_attrs
                if col.key in column_names
            }

        relations = (
            self._relations_cache
            if self._relations_cache is not None
            else ModelDeclaration(self.model).relations
        )
        for rel_name, rel in relations.items():
            if profile in rel.profiles and rel_name in obj.__dict__:
                kwargs[rel_name] = self._serialize_related(getattr(obj, rel_name))

        if projection_values:
            kwargs.update(projection_values)

        return to_struct(self.model, kwargs)

    def _serialize_related(self, value: Any) -> Any:
        """Build the related model structs for loaded ORM relationship values.

        The same shape the read path assembles, so the output field's
        annotation decides the final form on both paths.
        """
        if value is None:
            return None
        if isinstance(value, list):
            return [self._serialize_related(item) for item in value]
        if hasattr(value, "__mapper__"):
            rel_mapper = inspect(value).mapper
            columns = {col.key: getattr(value, col.key) for col in rel_mapper.column_attrs}
            struct_cls = getattr(type(value), "__struct_cls__", None)
            return columns if struct_cls is None else to_struct(struct_cls, columns)
        return value

    def to_output_from_payload(self, payload: dict[str, Any]) -> Any:
        """Build output from a cached dict payload."""
        return msgspec.convert(dict(payload), type=self.model)

    def _mutation_tags(self, obj: Any) -> frozenset[str]:
        table_name = self._table_name
        obj_id = self._key_of(obj)
        tags: set[str] = {f"{table_name}:list"}
        if obj_id is not None:
            tags.add(f"{table_name}:id:{obj_id}")

        column_keys = self._all_sa_column_keys
        if column_keys is None:
            column_keys = tuple(col.key for col in inspect(obj).mapper.column_attrs)
        for key in column_keys:
            value = getattr(obj, key, None)
            if value is not None:
                tags.add(f"{table_name}:{key}:{value}")
        return frozenset(tags)

    @abstractmethod
    def _session_scope(
        self, session: AsyncSession | None = None, *, write: bool
    ) -> AbstractAsyncContextManager[AsyncSession]:
        """Open the session the operation runs in, reusing *session* when given.

        ``write`` is the operation's intent, which the invocation scope checks.
        """


class SQLAlchemyCreateMixin(SQLAlchemyContextMixin[OutputT, IdT], Generic[OutputT, IdT]):
    """Mixin providing the ``create`` operation for SQLAlchemy repositories."""

    async def create(self, data: msgspec.Struct | Mapping[str, Any]) -> OutputT:
        """Persist one entity and return its output struct."""
        write = self._writes.creation(data)
        obj = self._effective_sa_model(**self._encode_columns(self._writes.materialize(write)))
        async with self._session_scope(write=True) as scoped_session:
            scoped_session.add(obj)
            await scoped_session.flush()
            await scoped_session.refresh(obj)

            record_mutation(
                MutationEvent(
                    entity=self.entity_name,
                    op="create",
                    ids=(self._key_of(obj),),
                    changed_fields=frozenset(write.values),
                    tags=self._mutation_tags(obj),
                )
            )
            return cast(OutputT, self._to_output(obj))


class SQLAlchemyBulkCreateMixin(SQLAlchemyContextMixin[OutputT, IdT], Generic[OutputT, IdT]):
    """Mixin providing the ``create_many`` operation for SQLAlchemy repositories."""

    async def create_many(
        self,
        data: Sequence[msgspec.Struct | Mapping[str, Any]],
        *,
        on_conflict: OnConflict = OnConflict.ERROR,
    ) -> tuple[OutputT, ...]:
        """Validate the entire batch and persist it in one transaction.

        Rows with the same adjacent column shape share an INSERT, preserving
        input order and allowing each omitted destination value to fill. With
        ``IGNORE``, an existing primary key is skipped.

        Args:
            data: Commands to persist.
            on_conflict: Whether an existing primary key raises or is skipped.

        Returns:
            The inserted output structs in input order: one per input with
            ``ERROR``, only the inserted rows with ``IGNORE``.

        Raises:
            Conflict: On a constraint violation, including an existing
                primary key with ``ERROR``.
            UnsupportedQuery: With ``IGNORE``, on a dialect other than
                PostgreSQL and SQLite or on a dialect without RETURNING.
        """
        rows = [
            self._encode_columns(self._writes.materialize(self._writes.creation(item)))
            for item in data
        ]
        if not rows:
            return ()
        async with self._session_scope(write=True) as scoped_session:
            dialect = scoped_session.get_bind().dialect
            statement = (
                self._insert_statement(dialect.name, on_conflict)
                if dialect.insert_returning
                else None
            )
            if statement is not None:
                objs = []
                for _, group in groupby(rows, key=frozenset):
                    batch = list(group)
                    if (
                        on_conflict is OnConflict.IGNORE
                        and not batch[0]
                        and dialect.name == "sqlite"
                    ):
                        objs.extend(await self._insert_default_rows(scoped_session, len(batch)))
                    else:
                        objs.extend(await self._insert_returning(scoped_session, statement, batch))
            elif on_conflict is OnConflict.IGNORE:
                raise UnsupportedQuery(
                    "create_many(on_conflict=IGNORE) needs "
                    "INSERT ... ON CONFLICT DO NOTHING RETURNING",
                    backend=self.backend_name,
                    model=self.model.__qualname__,
                )
            else:
                objs = await self._insert_and_reselect(scoped_session, rows)
            if objs:
                self._record_bulk_create(objs, rows)
            return tuple(cast(OutputT, self._to_output(obj)) for obj in objs)

    async def _insert_returning(
        self, session: AsyncSession, statement: Any, rows: list[dict[str, Any]]
    ) -> list[Any]:
        """Insert *rows* with *statement*, chunk by chunk, and return the inserted rows."""
        budget = session.get_bind().dialect.insertmanyvalues_max_parameters
        size = max(1, budget // len(rows[0])) if rows[0] else 1
        objs: list[Any] = []
        for start in range(0, len(rows), size):
            result = await session.execute(statement.values(rows[start : start + size]))
            objs.extend(result.scalars().all())
        return objs

    async def _insert_default_rows(self, session: AsyncSession, count: int) -> list[Any]:
        """Insert rows where DEFAULT VALUES cannot take a targeted conflict clause."""
        table = self._effective_sa_model.__table__
        statement = insert(self._effective_sa_model).returning(self._effective_sa_model)
        inserted = []
        for _ in range(count):
            try:
                result = await session.execute(statement)
                row = result.scalar_one()
            except IntegrityError as exc:
                if not IntegrityViolation.from_integrity_error(exc).is_primary_key(
                    table.primary_key.name
                ):
                    raise
            else:
                inserted.append(row)
        return inserted

    def _insert_statement(self, dialect_name: str, on_conflict: OnConflict) -> Any | None:
        """Return the ``INSERT ... RETURNING`` statement, without values, *on_conflict* uses.

        Returns:
            The statement, or ``None`` when *on_conflict* is ``IGNORE`` and the
            dialect has no ``ON CONFLICT DO NOTHING``.
        """
        sa_model = self._effective_sa_model
        ignoring: Any
        match on_conflict, dialect_name:
            case OnConflict.ERROR, _:
                return insert(sa_model).returning(sa_model)
            case OnConflict.IGNORE, "postgresql":
                ignoring = postgresql.insert(sa_model)
            case OnConflict.IGNORE, "sqlite":
                ignoring = sqlite.insert(sa_model)
            case _:
                return None
        return ignoring.on_conflict_do_nothing(index_elements=self._id_columns()).returning(
            sa_model
        )

    async def _insert_and_reselect(
        self, session: AsyncSession, rows: list[dict[str, Any]]
    ) -> list[Any]:
        sa_model = self._effective_sa_model
        objs = [sa_model(**row) for row in rows]
        session.add_all(objs)
        await session.flush()
        ids = [self._key_of(obj) for obj in objs]
        columns = self._id_columns()
        key = columns[0] if len(columns) == 1 else tuple_(*columns)
        result = await session.execute(select(sa_model).where(key.in_(ids)))
        reselected: list[Any] = list(result.scalars())
        by_id = {self._key_of(obj): obj for obj in reselected}
        return [by_id[obj_id] for obj_id in ids]

    def _record_bulk_create(self, objs: list[Any], rows: list[dict[str, Any]]) -> None:
        record_mutation(
            MutationEvent(
                entity=self.entity_name,
                op="create",
                ids=tuple(self._key_of(obj) for obj in objs),
                changed_fields=frozenset(key for row in rows for key in row),
                tags=frozenset().union(*(self._mutation_tags(obj) for obj in objs)),
            )
        )


class SQLAlchemyReadMixin(SQLAlchemyContextMixin[OutputT, IdT], Generic[OutputT, IdT]):
    """Read operations for SQLAlchemy repositories.

    Class attributes:
        allowed_filter_fields: Whitelist of field names permitted in
            :meth:`list_with_query` filters. An empty frozenset allows all.
    """

    allowed_filter_fields: frozenset[str] = frozenset()

    async def get_by_id(
        self,
        obj_id: IdT,
        profile: str = "default",
    ) -> OutputT | None:
        """Fetch one entity by id with optional profile-aware loading.

        A composite primary key is passed as a tuple of every key value, in
        key order.

        Raises:
            ValueError: If the key is composite and *obj_id* does not hold
                every key value.
        """
        clause = self._id_clause(obj_id)
        async with self._session_scope(write=False) as scoped_session:
            core_model = self._effective_core_model
            stmt = core_model.select(profile).where(clause).limit(1)
            loaded = await core_model.fetch_one(scoped_session, stmt, profile=profile)
            return cast(OutputT | None, loaded)

    async def get_by(
        self,
        field: str,
        value: Any,
        profile: str = "default",
    ) -> OutputT | None:
        """Fetch one entity by equality over an arbitrary column field."""
        async with self._session_scope(write=False) as scoped_session:
            core_model = self._effective_core_model
            column = self._column_for_field(field)
            stmt = core_model.select(profile).where(column == to_comparison_value(column, value))
            stmt = stmt.limit(1)
            loaded = await core_model.fetch_one(scoped_session, stmt, profile=profile)
            return cast(OutputT | None, loaded)

    async def list_paginated(
        self,
        page_params: PageParams,
        filter_params: FilterParams | None = None,
        profile: str = "default",
    ) -> PageResult[OutputT]:
        """Fetch a paginated entity list and total count."""
        async with self._session_scope(write=False) as scoped_session:
            core_model = self._effective_core_model
            stmt = core_model.select(profile).order_by(*self._id_columns())
            stmt = self._apply_offset_page_filters(stmt, filter_params)

            paged_stmt = stmt.offset(page_params.offset).limit(page_params.limit)
            paged_stmt = paged_stmt.add_columns(func.count().over().label(_TOTAL_COUNT_ALIAS))
            loaded_items, total_count = await core_model.fetch_all_with_total(
                scoped_session,
                paged_stmt,
                profile=profile,
                total_alias=_TOTAL_COUNT_ALIAS,
            )
            items = cast(list[OutputT], loaded_items)
            if not items and page_params.page > 1:
                count_stmt = select(func.count()).select_from(self._effective_sa_model)
                count_stmt = self._apply_offset_page_filters(count_stmt, filter_params)
                total_count = await self._count_matching(scoped_session, count_stmt)
            return PageResult.from_page(items, total_count, page_params)

    async def list_with_query(
        self,
        query: QuerySpec,
        profile: str = "default",
    ) -> PageResult[OutputT] | CursorResult[OutputT]:
        """Fetch entities using a structured
        :class:`~loom.core.stores.repository.query.QuerySpec`.

        Supports offset and cursor pagination, structured filters, and
        explicit sort directives.

        Args:
            query: Structured query specification.
            profile: Loading profile name for eager-load options.

        Returns:
            :class:`~loom.core.stores.repository.query.PageResult` for offset
            queries, :class:`~loom.core.stores.repository.query.CursorResult`
            for cursor queries.
        """
        async with self._session_scope(write=False) as scoped_session:
            sa_model = self._effective_sa_model
            compiler = QuerySpecCompiler(
                sa_model,
                self._id_columns(),
                self.allowed_filter_fields,
                backend=self.backend_name,
                model=self.model,
                cursor_codec=self.cursor_codec,
                scope=self._cursor_scope(),
                columns=self._cursor_columns,
            )
            core_model = self._effective_core_model

            if query.pagination == PaginationMode.CURSOR:
                return await self._list_with_query_cursor(
                    scoped_session,
                    query=query,
                    profile=profile,
                    compiler=compiler,
                    core_model=core_model,
                )

            return await self._list_with_query_offset(
                scoped_session,
                query=query,
                profile=profile,
                compiler=compiler,
                core_model=core_model,
            )

    def cache_scope(self) -> str:
        """Every session setting the caller's transactions start with; ``""`` when none.

        Implements :class:`~loom.core.stores.repository.session_scope.SupportsCacheScope`.
        A row-level policy may read any setting, not only ``loom.scope.*``, so
        all of them partition the cache; the ``loom.scope.*`` ones are among
        them, so this tells apart every caller the cursor tokens do.
        """
        return _encode_settings(self.session_manager.current_settings())

    def _cursor_scope(self) -> str:
        """The row-level-security scope values cursors are bound to; ``""`` when unscoped."""
        settings = self.session_manager.current_settings()
        return _encode_settings({k: v for k, v in settings.items() if k.startswith(SCOPE_PREFIX)})

    async def _list_with_query_cursor(
        self,
        scoped_session: AsyncSession,
        *,
        query: QuerySpec,
        profile: str,
        compiler: QuerySpecCompiler,
        core_model: Any,
    ) -> CursorResult[OutputT]:
        cursor_stmt = compiler.compile_cursor(query, base_stmt=core_model.select(profile))
        loaded = await core_model.fetch_all(scoped_session, cursor_stmt, profile=profile)
        return cast(
            CursorResult[OutputT],
            compiler.paginate_cursor(cast(list[Any], loaded), query),
        )

    async def _list_with_query_offset(
        self,
        scoped_session: AsyncSession,
        *,
        query: QuerySpec,
        profile: str,
        compiler: QuerySpecCompiler,
        core_model: Any,
    ) -> PageResult[OutputT]:
        offset_stmt = compiler.compile_offset(
            query,
            base_stmt=core_model.select(profile),
        )
        offset_stmt = offset_stmt.add_columns(func.count().over().label(_TOTAL_COUNT_ALIAS))
        loaded_items, total_count = await core_model.fetch_all_with_total(
            scoped_session,
            offset_stmt,
            profile=profile,
            total_alias=_TOTAL_COUNT_ALIAS,
        )
        items = cast(list[OutputT], loaded_items)
        if not items and query.page > 1:
            total_count = await self._count_matching(scoped_session, compiler.compile_count(query))
        page_params = PageParams(page=query.page, limit=query.limit)
        return PageResult.from_page(items, total_count or 0, page_params)

    async def _count_matching(self, scoped_session: AsyncSession, count_stmt: Any) -> int:
        """Count the filtered rows when a page past the end yields no windowed total."""
        result = await scoped_session.execute(count_stmt)
        return int(result.scalar() or 0)

    async def exists(self, obj_id: IdT) -> bool:
        """Check whether an entity exists by id; a composite key as in :meth:`get_by_id`."""
        return await self._exists_where(self._id_clause(obj_id))

    async def exists_by(self, field: str, value: Any) -> bool:
        """Check whether an entity exists by an arbitrary column field."""
        column = self._column_for_field(field)
        return await self._exists_where(column == to_comparison_value(column, value))

    async def _exists_where(self, clause: Any) -> bool:
        async with self._session_scope(write=False) as scoped_session:
            result = await scoped_session.execute(select(exists().where(clause)))
            return bool(result.scalar())

    async def count(self) -> int:
        """Return the total number of entities in the repository.

        Returns:
            Total row count as an integer.
        """
        async with self._session_scope(write=False) as scoped_session:
            stmt = select(func.count()).select_from(self._effective_sa_model)
            result = await scoped_session.execute(stmt)
            return int(result.scalar() or 0)


class SQLAlchemyUpdateMixin(SQLAlchemyContextMixin[OutputT, IdT], Generic[OutputT, IdT]):
    """Mixin providing the ``update`` operation for SQLAlchemy repositories."""

    async def update(self, obj_id: IdT, data: msgspec.Struct | Mapping[str, Any]) -> OutputT | None:
        """Apply partial updates using UPDATE RETURNING and return the updated output struct.

        Executes a single round-trip ``UPDATE ... RETURNING`` statement instead of
        a ``SELECT`` followed by a ``flush``.  Server-side ``onupdate`` expressions
        (e.g. ``updated_at = func.now()``) are included automatically.

        Args:
            obj_id: Primary key of the entity to update; a tuple of every key
                value, in key order, when the key is composite.
            data: Named struct or mapping carrying the partial update.

        Returns:
            The updated entity output struct, or ``None`` if not found.

        Raises:
            InvalidUse: If the key is composite and *obj_id* does not hold
                every key value, or if the patch writes an unknown or fixed field.
            InvalidValue: If a supplied value violates the column contract.
        """
        write = self._writes.patch(obj_id, data)
        values = self._encode_columns(write.values)
        async with self._session_scope(write=True) as scoped_session:
            sa_model = self._effective_sa_model
            if write.is_empty:
                raw = await scoped_session.get(sa_model, self._id_values(obj_id))
                return cast(OutputT, self._to_output(raw)) if raw is not None else None

            stmt = (
                sa_update(sa_model)
                .where(self._id_clause(obj_id))
                .values(
                    {
                        **values,
                        **{name: _UPDATE_FILLS[fill]() for name, fill in write.store_fills.items()},
                    }
                )
                .returning(sa_model)
                .execution_options(synchronize_session=False, populate_existing=True)
            )
            obj = (await scoped_session.execute(stmt)).scalars().one_or_none()
            if obj is None:
                return None
            record_mutation(
                MutationEvent(
                    entity=self.entity_name,
                    op="update",
                    ids=(obj_id,),
                    changed_fields=frozenset(values.keys()),
                    tags=self._mutation_tags(obj),
                )
            )
            return cast(OutputT, self._to_output(obj))


class SQLAlchemyDeleteMixin(SQLAlchemyContextMixin[OutputT, IdT], Generic[OutputT, IdT]):
    """Mixin providing the ``delete`` operation for SQLAlchemy repositories."""

    async def delete(self, obj_id: IdT) -> bool:
        """Delete one entity by id; a composite key is a tuple as in :meth:`update`."""
        identity = self._id_values(obj_id)
        async with self._session_scope(write=True) as scoped_session:
            sa_model = self._effective_sa_model
            obj = await scoped_session.get(sa_model, identity)
            if obj is None:
                return False
            tags = self._mutation_tags(obj)
            await scoped_session.delete(obj)

            record_mutation(
                MutationEvent(
                    entity=self.entity_name,
                    op="delete",
                    ids=(obj_id,),
                    tags=tags,
                )
            )
            return True


def _encode_settings(settings: Mapping[str, str]) -> str:
    """Encode *settings* as a canonical string, sorted JSON pairs; ``""`` when empty."""
    return msgspec.json.encode(sorted(settings.items())).decode() if settings else ""
