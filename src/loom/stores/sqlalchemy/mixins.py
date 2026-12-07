from __future__ import annotations

from abc import abstractmethod
from collections.abc import Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from decimal import Decimal
from itertools import groupby
from operator import itemgetter
from typing import TYPE_CHECKING, Any, ClassVar, Generic, cast

import msgspec
from sqlalchemy import and_, exists, func, insert, inspect, select, tuple_
from sqlalchemy import update as sa_update
from sqlalchemy.dialects import postgresql, sqlite
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql import sqltypes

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
from loom.core.stores.repository.record import (
    CLIENT_FILL_GENERATORS,
    RecordCreation,
    RecordUpdate,
    RecordWrite,
    RecordWrites,
    WriteCapabilities,
)
from loom.core.stores.uow.scope import current_scope
from loom.stores.sqlalchemy.query_compiler.compiler import QuerySpecCompiler
from loom.stores.sqlalchemy.rls.provider import SCOPE_PREFIX
from loom.stores.sqlalchemy.schema import SQL_FILL_EXPRESSIONS, get_compiled, get_compiled_core
from loom.stores.sqlalchemy.values import (
    to_comparison_value,
)

if TYPE_CHECKING:
    from sqlalchemy.engine import Dialect
    from sqlalchemy.types import TypeEngine

    from loom.stores.sqlalchemy.session_manager import SessionManager

_SENTINEL = object()
_TOTAL_COUNT_ALIAS = "__loom_total_count"
_SQL_WRITE_CAPABILITIES = WriteCapabilities(
    {**CLIENT_FILL_GENERATORS, StoreFill.NOW: None, StoreFill.GENERATED_ID: None}
)


class SQLAlchemyContextMixin(Generic[OutputT, IdT]):
    """Shared context and helper methods for all SQLAlchemy repository mixins."""

    backend_name: ClassVar[str]
    model: type[Any]
    session_manager: SessionManager
    cursor_codec: CursorCodec
    _writes: RecordWrites
    _sa_model: type[Any] | None = None
    _primary_key: PrimaryKey
    _column_field_names: frozenset[str] | None = None
    _json_column_names: frozenset[str] = frozenset()
    _cursor_columns: Mapping[str, Any]
    _output_column_keys: tuple[str, ...] | None = None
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
        self._writes = RecordWrites(self.model, _SQL_WRITE_CAPABILITIES)
        self._sa_model = sa
        schema = self._writes.schema
        declaration = ModelDeclaration(self.model)
        self._primary_key = schema.primary_key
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
        return self._effective_sa_model(
            **self._encode_columns(self._writes.materialize(write).values)
        )

    @property
    def entity_name(self) -> str:
        """Return normalized entity name for mutation tracking."""
        return self._writes.schema.entity_name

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
        """Encode decided values for the mapped SQL types, preserving Python None."""
        return {
            name: to_column_value(value, json=name in self._json_column_names)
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

    @abstractmethod
    def _session_scope(
        self, session: AsyncSession | None = None, *, write: bool
    ) -> AbstractAsyncContextManager[AsyncSession]:
        """Open the session the operation runs in, reusing *session* when given.

        ``write`` is the operation's intent, which the invocation scope checks.
        """


class SQLAlchemyWriteMixin(
    SQLAlchemyContextMixin[OutputT, IdT], RecordCreation[OutputT], RecordUpdate[OutputT]
):
    """Apply prepared record writes in a single SQLAlchemy session."""

    async def _insert(
        self, writes: Sequence[RecordWrite], on_conflict: OnConflict
    ) -> tuple[OutputT, ...]:
        """Insert adjacent rows of the same column shape together, in input order."""
        rows = [self._encode_columns(write.values) for write in writes]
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
                    objs.extend(
                        await self._insert_returning(
                            scoped_session, statement, list(group), on_conflict
                        )
                    )
            elif on_conflict is OnConflict.IGNORE:
                raise UnsupportedQuery(
                    "create_many(on_conflict=IGNORE) needs "
                    "INSERT ... ON CONFLICT DO NOTHING RETURNING",
                    backend=self.backend_name,
                    model=self.model.__qualname__,
                )
            else:
                objs = await self._insert_and_reselect(scoped_session, rows)
            return tuple(cast(OutputT, self._to_output(obj)) for obj in objs)

    async def _insert_returning(
        self,
        session: AsyncSession,
        statement: Any,
        rows: list[dict[str, Any]],
        on_conflict: OnConflict,
    ) -> list[Any]:
        """Return inserted rows in parameter order, omitting skipped conflicts."""
        model = self._effective_sa_model
        if len(rows) == 1:
            return list(await session.scalars(statement.values(rows[0]).returning(model)))

        dialect = session.get_bind().dialect
        has_keys = all(name in rows[0] for name in self._primary_key.names)
        comparable = has_keys and self._insert_keys_round_trip(rows, dialect)
        supplied_rowid = (
            has_keys
            and dialect.name == "sqlite"
            and model.__table__.autoincrement_column is not None
        )
        if (
            dialect.use_insertmanyvalues
            and dialect.insert_executemany_returning_sort_by_parameter_order
            and ((on_conflict is OnConflict.ERROR and not supplied_rowid) or not comparable)
        ):
            options: dict[str, Any] = {"render_nulls": True}
            if has_keys and not comparable:
                options["insertmanyvalues_page_size"] = 1
            returning = statement.returning(
                model, sort_by_parameter_order=comparable or not has_keys
            )
            return list(await session.scalars(returning, rows, execution_options=options))

        if not has_keys and on_conflict is OnConflict.ERROR:
            return await self._insert_and_reselect(session, rows)

        statement = statement.returning(model)
        key_of = itemgetter(*self._primary_key.names)
        size = max(1, dialect.insertmanyvalues_max_parameters // len(rows[0])) if comparable else 1
        objs: list[Any] = []
        for start in range(0, len(rows), size):
            chunk = rows[start : start + size]
            inserted = await session.scalars(statement.values(chunk))
            if size > 1:
                positions: dict[Any, int] = {}
                for index, row in enumerate(chunk):
                    positions.setdefault(key_of(row), index)
                objs.extend(sorted(inserted, key=lambda obj: positions[self._key_of(obj)]))
            else:
                objs.extend(inserted)
        return objs

    def _insert_keys_round_trip(self, rows: list[dict[str, Any]], dialect: Dialect) -> bool:
        """Check storage conversions that can change supplied key values."""
        for column in self._id_columns():
            name, sql_type = column.key, column.type
            if isinstance(sql_type, sqltypes.Numeric):
                if not dialect.supports_native_decimal:
                    read = cast("TypeEngine[Any]", sql_type).result_processor(dialect, None)
                    if read and any(read(float(row[name])) != row[name] for row in rows):
                        return False
                elif sql_type.precision is not None:
                    scale = sql_type.scale or 0
                    for row in rows:
                        _, digits, exponent = Decimal(row[name]).as_tuple()
                        if not isinstance(exponent, int):
                            return False
                        if any(digits[max(0, len(digits) + exponent + scale) :]):
                            return False
            if isinstance(sql_type, (postgresql.INET, postgresql.TSVECTOR)) or (
                dialect.name == "postgresql" and isinstance(sql_type, sqltypes.REAL)
            ):
                return False
            if (
                dialect.name == "sqlite"
                and isinstance(sql_type, (sqltypes.DateTime, sqltypes.Time))
                and any(row[name].tzinfo is not None for row in rows)
            ):
                return False
        return True

    def _insert_statement(self, dialect_name: str, on_conflict: OnConflict) -> Any | None:
        """Return the INSERT statement, without values, *on_conflict* uses.

        Returns:
            The statement, or ``None`` when *on_conflict* is ``IGNORE`` and the
            dialect has no ``ON CONFLICT DO NOTHING``.
        """
        sa_model = self._effective_sa_model
        ignoring: Any
        match on_conflict, dialect_name:
            case OnConflict.ERROR, _:
                return insert(sa_model)
            case OnConflict.IGNORE, "postgresql":
                ignoring = postgresql.insert(sa_model)
            case OnConflict.IGNORE, "sqlite":
                ignoring = sqlite.insert(sa_model)
            case _:
                return None
        return ignoring.on_conflict_do_nothing(index_elements=self._id_columns())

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
        result = await session.execute(
            select(sa_model).where(key.in_(ids)).execution_options(populate_existing=True)
        )
        reselected: list[Any] = list(result.scalars())
        by_id = {self._key_of(obj): obj for obj in reselected}
        return [by_id[obj_id] for obj_id in ids]

    async def _apply(self, obj_id: IdT, write: RecordWrite) -> OutputT | None:
        """Update decided columns and refresh any ORM instance already in the session."""
        values = self._encode_columns(write.values)
        async with self._session_scope(write=True) as scoped_session:
            sa_model = self._effective_sa_model
            stmt = (
                sa_update(sa_model)
                .where(self._id_clause(obj_id))
                .values(
                    {
                        **values,
                        **{
                            name: SQL_FILL_EXPRESSIONS[fill]()
                            for name, fill in write.store_fills.items()
                        },
                    }
                )
                .returning(sa_model)
                .execution_options(synchronize_session=False, populate_existing=True)
            )
            obj = (await scoped_session.execute(stmt)).scalars().one_or_none()
            return None if obj is None else cast(OutputT, self._to_output(obj))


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
            await scoped_session.delete(obj)

            if (scope := current_scope()) is not None:
                scope.collect_mutation(
                    lambda: MutationEvent.deleted(self._writes.schema, obj, obj_id)
                )
            return True


def _encode_settings(settings: Mapping[str, str]) -> str:
    """Encode *settings* as a canonical string, sorted JSON pairs; ``""`` when empty."""
    return msgspec.json.encode(sorted(settings.items())).decode() if settings else ""
