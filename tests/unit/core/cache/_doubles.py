"""Counting doubles for the cached repository suites.

The cache read path is judged by how many round trips it makes, which cannot
be observed from its return values, so both collaborators count their calls.
The cache backend serializes with msgpack exactly like the production
serializer: a cached index round-trips its ids through it, which turns a
``UUID`` or a ``date`` into a string, and the read path has to cope with that.
"""

from __future__ import annotations

import asyncio
import random
from collections import Counter
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from datetime import date
from typing import Any, Generic, NamedTuple, Protocol, TypeVar, cast
from uuid import UUID

import msgspec
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from loom.core.cache import (
    CacheConfig,
    CachedCalls,
    CachedRepository,
    CacheGateway,
    CacheStore,
    CacheWriteError,
    GenerationalDependencyResolver,
)
from loom.core.cache.decorators import cache_query, cached
from loom.core.cache.result_codec import EncodedResult
from loom.core.command import Command
from loom.core.engine.post_commit import PostCommitChannel
from loom.core.model import (
    BaseModel,
    Cardinality,
    ColumnField,
    EncryptedField,
    ProjectionField,
    RelationField,
)
from loom.core.model.introspection import ModelDeclaration
from loom.core.projection.loaders import JoinFieldsLoader
from loom.core.stores.catalog import DEFAULT_STORE
from loom.core.stores.repository import (
    CursorCodec,
    FilterParams,
    PageParams,
    PageResult,
    Repository,
    RepositoryBuildContext,
)
from loom.core.stores.repository.capabilities import Listable, OnConflict, Readable
from loom.core.stores.repository.mutation import MutationEvent
from loom.core.stores.repository.query import (
    CursorResult,
    FilterOp,
    PaginationMode,
    QuerySpec,
)
from loom.core.stores.uow.coordinator import OrderedCommits
from loom.core.stores.uow.scope import Frame, InvocationScope
from loom.stores.sqlalchemy.query_compiler import UnsafeFilterError
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository, with_session_scope
from loom.stores.sqlalchemy.session_manager import SessionManager
from loom.testing import make
from tests.unit.core._doubles import ExternalReview, RecordEvent
from tests.unit.core.uow._coordinator_fakes import (
    Factory,
    Ledger,
    PhasedStore,
    StoreFactory,
)

T = TypeVar("T")

TAG_KEY_PREFIX = "tag:"


class EntityOut(msgspec.Struct):
    id: int
    name: str


class CreateEntity(msgspec.Struct):
    name: str


class UpdateEntity(msgspec.Struct, kw_only=True):
    name: str | msgspec.UnsetType = msgspec.UNSET


class EntityModel:
    __name__ = "EntityModel"


class _MemoryCacheStore:
    def __init__(self) -> None:
        self.data: dict[str, Any] = {}

    def wrap(
        self, repository: _FakeRepository, config: CacheConfig
    ) -> tuple[CachedRepository[EntityOut, CreateEntity, UpdateEntity, int], _RecordingResolver]:
        resolver = _RecordingResolver(self)
        wrapped = CachedRepository(
            repository, config=config, cache=self, dependency_resolver=resolver
        )
        return wrapped, resolver

    async def get_value(self, key: str, *, type: type[T] | None = None) -> T | Any | None:
        value = self.data.get(key)
        if value is None or type is None:
            return value
        if isinstance(value, dict):
            return type(**value)
        return value

    async def set_value(self, key: str, value: Any, ttl: int | None = None) -> None:
        _ = ttl
        self.data[key] = value

    async def multi_get_values(
        self, keys: list[str], *, type: type[T] | None = None
    ) -> list[T | Any | None]:
        result: list[T | Any | None] = []
        for key in keys:
            value = self.data.get(key)
            if value is None or type is None:
                result.append(value)
            elif isinstance(value, dict):
                result.append(type(**value))
            else:
                result.append(value)
        return result

    async def multi_set_values(self, pairs: list[tuple[str, Any]], ttl: int | None = None) -> None:
        _ = ttl
        for key, value in pairs:
            self.data[key] = value

    async def exists(self, key: str) -> bool:
        return key in self.data

    async def delete(self, key: str) -> int:
        if key not in self.data:
            return 0
        del self.data[key]
        return 1

    async def delete_many(self, keys: list[str]) -> int:
        deleted = 0
        for key in keys:
            if key in self.data:
                del self.data[key]
                deleted += 1
        return deleted

    async def incr(self, key: str, delta: int = 1) -> int:
        current = int(self.data.get(key) or 0)
        current += delta
        self.data[key] = current
        return current

    async def close(self) -> None:
        return None


class _FakeSession:
    async def commit(self) -> None:
        return None

    async def rollback(self) -> None:
        return None

    async def close(self) -> None:
        return None


class _FakeSessionManager:
    async def __aenter__(self) -> _FakeSession:
        return _FakeSession()

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        _ = exc_type
        _ = exc
        _ = tb

    def session(self) -> _FakeSessionManager:
        return self


@cached
class _FakeRepository(Repository[EntityOut, CreateEntity, UpdateEntity, int]):
    model: type[Any] = EntityModel
    output_type = EntityOut

    def __init__(self) -> None:
        self.storage: dict[int, EntityOut] = {}
        self.get_calls = 0
        self.list_calls = 0
        self.query_calls = 0
        self.custom_calls = 0
        self.session_manager = _FakeSessionManager()

    def to_output_from_payload(self, payload: dict[str, Any]) -> EntityOut:
        return EntityOut(**payload)

    async def get_by_id(self, obj_id: int, profile: str = "default") -> EntityOut | None:
        _ = profile
        self.get_calls += 1
        return self.storage.get(obj_id)

    async def get_by(
        self,
        field: str,
        value: Any,
        profile: str = "default",
    ) -> EntityOut | None:
        _ = profile
        if field == "id":
            candidate = self.storage.get(int(value))
            self.get_calls += 1
            return candidate
        if field == "name":
            self.get_calls += 1
            for item in self.storage.values():
                if item.name == value:
                    return item
            return None
        raise ValueError(f"unsupported field: {field}")

    async def exists_by(self, field: str, value: Any) -> bool:
        return await self.get_by(field, value) is not None

    async def count(self) -> int:
        return len(self.storage)

    async def list_paginated(
        self,
        page_params: PageParams,
        filter_params: FilterParams | None = None,
        profile: str = "default",
    ) -> PageResult[EntityOut]:
        _ = filter_params
        _ = profile
        self.list_calls += 1
        values = list(self.storage.values())
        start = page_params.offset
        end = start + page_params.limit
        items = values[start:end]
        return PageResult.from_page(items, len(values), page_params)

    async def list_with_query(
        self,
        query: QuerySpec,
        profile: str = "default",
    ) -> PageResult[EntityOut] | CursorResult[EntityOut]:
        _ = profile
        self.query_calls += 1
        if query.pagination == PaginationMode.CURSOR:
            values = tuple(list(self.storage.values())[: query.limit])
            return CursorResult(items=values, next_cursor=None, has_next=False)
        page = make(PageParams, page=query.page, limit=query.limit)
        return await self.list_paginated(page, profile=profile)

    async def create(self, data: CreateEntity) -> EntityOut:
        new_id = len(self.storage) + 1
        out = EntityOut(id=new_id, name=data.name)
        self.storage[new_id] = out
        return out

    async def update(self, obj_id: int, data: UpdateEntity) -> EntityOut | None:
        existing = self.storage.get(obj_id)
        if existing is None:
            return None
        fields = msgspec.to_builtins(data)
        next_name = fields.get("name", existing.name)
        updated = EntityOut(id=obj_id, name=next_name)
        self.storage[obj_id] = updated
        return updated

    async def delete(self, obj_id: int) -> bool:
        if obj_id not in self.storage:
            return False
        del self.storage[obj_id]
        return True

    @cache_query(scope="list")
    async def find_names(self, prefix: str) -> list[str]:
        self.custom_calls += 1
        return [item.name for item in self.storage.values() if item.name.startswith(prefix)]

    @cache_query(scope="entity")
    async def count_related_notes(self, entity_id: int) -> int:
        _ = entity_id
        self.custom_calls += 1
        return len(self.storage)


class _RecordingResolver(GenerationalDependencyResolver):
    def __init__(self, cache: CacheStore) -> None:
        super().__init__(cache)
        self.events: list[MutationEvent] = []

    async def bump_from_events(self, events: tuple[MutationEvent, ...]) -> None:
        self.events.extend(events)
        await super().bump_from_events(events)

    def list_generation(self, entity: str) -> int:
        """Read the generation of an entity's list tag during a commit drain."""
        cache = self._cache
        assert isinstance(cache, _MemoryCacheStore)
        return int(cache.data.get(self._tag_key(f"{entity}:list")) or 0)


class ModelWithDependsOn(BaseModel):
    __tablename__ = "products"
    id: int = ColumnField(primary_key=True)
    reviews: list[dict[str, Any]] = RelationField(
        foreign_key="product_id",
        cardinality=Cardinality.ONE_TO_MANY,
        depends_on=("product_reviews:product_id",),
    )
    note_count: int = ProjectionField(
        loader=None,
        depends_on=("product_notes:product_id",),
        default=0,
    )


class AutoReview(BaseModel):
    """Child model — used to resolve ONE_TO_MANY auto-inference."""

    __tablename__ = "auto_reviews"
    id: int = ColumnField(primary_key=True)
    product_id: int = ColumnField(foreign_key="auto_products.id")


class FakeLoaderWithModel:
    """Minimal loader stub that exposes a ``model`` attribute."""

    def __init__(self, model: type) -> None:
        self.model = model


class AutoProduct(BaseModel):
    """Parent model — no explicit ``depends_on`` on any field."""

    __tablename__ = "auto_products"
    id: int = ColumnField(primary_key=True)
    reviews: list[AutoReview] = RelationField(
        foreign_key="product_id",
        cardinality=Cardinality.ONE_TO_MANY,
    )
    review_count: int = ProjectionField(
        loader=FakeLoaderWithModel(model=AutoReview),
        default=0,
    )


class ProductWithMatchingRelations(AutoProduct):
    """Product whose projection can infer a dependency from two relations."""

    reviews: list[AutoReview] = RelationField(
        foreign_key="auto_reviews.product_id",
        cardinality=Cardinality.ONE_TO_MANY,
        depends_on=("review_summary:product_id",),
    )
    alternate_reviews: list[AutoReview] = RelationField(
        foreign_key="alternate_id",
        cardinality=Cardinality.ONE_TO_MANY,
        depends_on=("alternate_summary:product_id",),
    )


class FqAutoChild(BaseModel):
    """Child model with fully-qualified FK string on the parent relation."""

    __tablename__ = "fq_auto_children"
    id: int = ColumnField(primary_key=True)
    parent_id: int = ColumnField(foreign_key="fq_auto_parents.id")


class FqAutoParent(BaseModel):
    """Parent model using fully-qualified FK format (``table.column``)."""

    __tablename__ = "fq_auto_parents"
    id: int = ColumnField(primary_key=True)
    children: list[FqAutoChild] = RelationField(
        foreign_key="fq_auto_children.parent_id",
        cardinality=Cardinality.ONE_TO_MANY,
    )


class ProductWithTablelessRelation(AutoProduct):
    __tablename__ = "products_with_tableless_relation"

    reviews: list[RecordEvent] = RelationField(
        foreign_key="product_id", cardinality=Cardinality.ONE_TO_MANY
    )


class ProductWithTablelessProjection(AutoProduct):
    __tablename__ = "products_with_tableless_projection"

    reviews: list[RecordEvent] = RelationField(
        foreign_key="product_id",
        cardinality=Cardinality.ONE_TO_MANY,
        depends_on=("event_summary:product_id",),
    )
    review_count: int = ProjectionField(loader=FakeLoaderWithModel(model=RecordEvent), default=0)


class ProductWithExternalRelation(AutoProduct):
    __tablename__ = "products_with_external_relation"

    reviews: list[ExternalReview] = RelationField(
        foreign_key="product_id", cardinality=Cardinality.ONE_TO_MANY
    )


class AcmeCacheWidget(BaseModel):
    """Row with an integer primary key."""

    __tablename__ = "widgets"

    id: int = ColumnField(primary_key=True)
    name: str = ColumnField(length=32)


class UuidWidget(BaseModel):
    """Row with a UUID primary key, which msgpack renders as a string."""

    __tablename__ = "uuid_widgets"

    id: UUID = ColumnField(primary_key=True)
    name: str = ColumnField(length=32)


class DateWidget(BaseModel):
    """Row with a date primary key, which msgpack also renders as a string."""

    __tablename__ = "date_widgets"

    id: date = ColumnField(primary_key=True)
    name: str = ColumnField(length=32)


class CodeWidget(BaseModel):
    """Row whose integer primary key is not named ``id``."""

    __tablename__ = "code_widgets"

    code: int = ColumnField(primary_key=True)
    name: str = ColumnField(length=32)


RowT = TypeVar("RowT", AcmeCacheWidget, UuidWidget, DateWidget, CodeWidget)


class WidgetCreate(msgspec.Struct):
    """Creation payload; only :class:`WritableRepository` applies it."""

    name: str


class WidgetUpdate(msgspec.Struct, kw_only=True):
    """Update payload; only :class:`WritableRepository` applies it."""

    name: str | msgspec.UnsetType = msgspec.UNSET


CACHE_CONFIG = make(CacheConfig, enabled=True, default_ttl=100, default_list_ttl=50)


class CountingCacheStore:
    """In-memory cache backend that serializes values and counts its batches.

    Attributes:
        data: Raw msgpack storage keyed by cache key; tests delete entries from
            it to simulate an eviction.
        multi_get_batches: Keys requested by each ``multi_get_values`` call.
        multi_set_batches: Keys written by each ``multi_set_values`` call.
        set_ttls: TTL received by each ``set_value`` call, in order.
        multi_set_ttls: TTL received by each ``multi_set_values`` call, in order.
        incr_keys: Keys received by every ``incr`` call, in the order the
            underlying coroutines started executing.
    """

    def __init__(self) -> None:
        self.data: dict[str, bytes] = {}
        self.multi_get_batches: list[list[str]] = []
        self.multi_set_batches: list[list[str]] = []
        self.set_ttls: list[int | None] = []
        self.multi_set_ttls: list[int | None] = []
        self.incr_keys: list[str] = []

    def entity_entries(self) -> list[str]:
        return [key for key in self.data if key.startswith("widget:") and ":list:" not in key]

    def wrap(self, repository: Any) -> CachedRepository[Any, Any, Any, Any]:
        return CachedRepository(
            repository,
            config=CACHE_CONFIG,
            cache=self,
            dependency_resolver=GenerationalDependencyResolver(self),
        )

    @property
    def tag_multi_get_calls(self) -> int:
        """Number of ``multi_get_values`` calls that read generation counters."""
        return sum(
            1
            for keys in self.multi_get_batches
            if keys and all(key.startswith(TAG_KEY_PREFIX) for key in keys)
        )

    def reset_counters(self) -> None:
        """Forget the recorded batches, keeping the stored values."""
        self.multi_get_batches.clear()
        self.multi_set_batches.clear()
        self.set_ttls.clear()
        self.multi_set_ttls.clear()
        self.incr_keys.clear()

    def _decode(self, key: str, target: type[T] | None) -> T | Any | None:
        raw = self.data.get(key)
        if raw is None:
            return None
        if target is None:
            return msgspec.msgpack.decode(raw)
        return msgspec.msgpack.decode(raw, type=target)

    async def get_value(self, key: str, *, type: type[T] | None = None) -> T | Any | None:
        return self._decode(key, type)

    async def set_value(self, key: str, value: Any, ttl: int | None = None) -> None:
        self.set_ttls.append(ttl)
        self.data[key] = msgspec.msgpack.encode(value)

    async def multi_get_values(
        self,
        keys: list[str],
        *,
        type: type[T] | None = None,
    ) -> list[T | Any | None]:
        self.multi_get_batches.append(list(keys))
        return [self._decode(key, type) for key in keys]

    async def multi_set_values(self, pairs: list[tuple[str, Any]], ttl: int | None = None) -> None:
        self.multi_set_ttls.append(ttl)
        self.multi_set_batches.append([key for key, _value in pairs])
        for key, value in pairs:
            self.data[key] = msgspec.msgpack.encode(value)

    async def exists(self, key: str) -> bool:
        return key in self.data

    async def delete(self, key: str) -> int:
        if key not in self.data:
            return 0
        del self.data[key]
        return 1

    async def delete_many(self, keys: list[str]) -> int:
        return sum([await self.delete(key) for key in keys])

    async def incr(self, key: str, delta: int = 1) -> int:
        self.incr_keys.append(key)
        current = int(self._decode(key, int) or 0) + delta
        self.data[key] = msgspec.msgpack.encode(current)
        return current

    async def close(self) -> None:
        return None


class CountingRepository(Repository[RowT, WidgetCreate, WidgetUpdate, Any], Generic[RowT]):
    """Read-only repository double that counts reads and honours ``<pk> IN (...)``.

    The primary key is whatever the row model declares (``id`` on
    :class:`AcmeCacheWidget`, ``code`` on :class:`CodeWidget`).  ``list_with_query``
    matches keys by equality, as a typed backend does — a SQLAlchemy
    ``DateTime`` column filtered with strings returns no rows — and returns
    the matches in reverse insertion order so a test can tell whether the
    caller re-orders them instead of trusting the backend order.  Offset
    queries build a :class:`PageParams` like the SQLAlchemy and Mongo
    repositories do, so an out-of-range limit raises here too.

    Attributes:
        model: Loom model of the rows, read by the wrapper to resolve the
            primary key; a test deletes it to stand for a repository that
            declares none.
        id_attribute: Name of the primary-key attribute of ``model``.
        storage: Rows keyed by primary key.
        get_by_id_calls: Number of ``get_by_id`` calls received.
        list_paginated_calls: Number of ``list_paginated`` calls received.
        list_with_query_calls: Number of ``list_with_query`` calls received.
        note_count_calls: Number of ``note_count`` calls received.
        queries: Every ``QuerySpec`` received, in order.
    """

    entity_name = "widget"

    def __init__(self, rows: Sequence[RowT], row_type: type[RowT]) -> None:
        self.model: type[RowT] = row_type
        self._row_type: type[RowT] = row_type
        self.id_attribute = make(ModelDeclaration, model=row_type).id_attribute
        self.storage: dict[Any, RowT] = {self.key_of(row): row for row in rows}
        self.get_by_id_calls = 0
        self.list_paginated_calls = 0
        self.list_with_query_calls = 0
        self.note_count_calls = 0
        self.queries: list[QuerySpec] = []

    def reset_counters(self) -> None:
        """Zero every call counter and forget the recorded queries."""
        self.get_by_id_calls = 0
        self.list_paginated_calls = 0
        self.list_with_query_calls = 0
        self.note_count_calls = 0
        self.queries.clear()

    def key_of(self, row: RowT) -> Any:
        """Return the primary key of *row*."""
        return getattr(row, self.id_attribute)

    def to_output_from_payload(self, payload: dict[str, Any]) -> RowT:
        """Rebuild a row from a cached builtins payload."""
        return msgspec.convert(payload, self._row_type)

    async def get_by_id(self, obj_id: Any, profile: str = "default") -> RowT | None:
        _ = profile
        self.get_by_id_calls += 1
        return self.storage.get(obj_id)

    async def get_by(self, field: str, value: Any, profile: str = "default") -> RowT | None:
        _ = profile
        if field != self.id_attribute:
            raise ValueError(f"unsupported field: {field}")
        return self.storage.get(value)

    @cache_query(scope="entity")
    async def note_count(self, obj_id: Any) -> int:
        """Entity-scoped cached read keyed by the primary key."""
        self.note_count_calls += 1
        row = self.storage.get(obj_id)
        return 0 if row is None else len(row.name)

    async def exists_by(self, field: str, value: Any) -> bool:
        return await self.get_by(field, value) is not None

    async def count(self) -> int:
        return len(self.storage)

    async def list_paginated(
        self,
        page_params: PageParams,
        filter_params: FilterParams | None = None,
        profile: str = "default",
    ) -> PageResult[RowT]:
        _ = filter_params
        _ = profile
        self.list_paginated_calls += 1
        values = list(self.storage.values())
        window = values[page_params.offset : page_params.offset + page_params.limit]
        return PageResult.from_page(window, len(values), page_params)

    async def list_with_query(
        self,
        query: QuerySpec,
        profile: str = "default",
    ) -> PageResult[RowT] | CursorResult[RowT]:
        _ = profile
        self.list_with_query_calls += 1
        self.queries.append(query)
        matched = self._matching_rows(query)
        if query.pagination is PaginationMode.CURSOR:
            return CursorResult(items=tuple(matched), next_cursor=None, has_next=False)
        page_params = make(PageParams, page=query.page, limit=query.limit)
        return PageResult.from_page(matched, len(matched), page_params)

    def _matching_rows(self, query: QuerySpec) -> list[RowT]:
        rows = list(reversed(list(self.storage.values())))
        if query.filters is None:
            return rows[: query.limit]
        wanted: set[Any] = set()
        for spec in query.filters.filters:
            if spec.field != self.id_attribute or spec.op is not FilterOp.IN:
                raise ValueError(f"unsupported filter: {spec}")
            wanted.update(spec.value)
        return [row for row in rows if self.key_of(row) in wanted][: query.limit]

    async def create(self, data: WidgetCreate) -> RowT:
        raise NotImplementedError("the counting double is read-only")

    async def update(self, obj_id: Any, data: WidgetUpdate) -> RowT | None:
        raise NotImplementedError("the counting double is read-only")

    async def delete(self, obj_id: Any) -> bool:
        raise NotImplementedError("the counting double is read-only")


class WritableRepository(CountingRepository[RowT], Generic[RowT]):
    """Counting double whose writes mutate ``storage``.

    ``create`` assigns the next free integer key, so it serves the
    integer-keyed rows (:class:`AcmeCacheWidget`, :class:`CodeWidget`).  The writes do
    not publish anything: the cached wrapper around this double is what
    turns them into mutation events.

    Attributes:
        all_names_calls: Number of ``all_names`` calls received.
    """

    def __init__(self, rows: Sequence[RowT], row_type: type[RowT]) -> None:
        super().__init__(rows, row_type)
        self.all_names_calls = 0

    @cache_query(scope="list")
    async def all_names(self) -> list[str]:
        """List-scoped cached read over every stored row."""
        self.all_names_calls += 1
        return [row.name for row in self.storage.values()]

    async def create(self, data: WidgetCreate) -> RowT:
        row = self._new_row(data)
        self.storage[self.key_of(row)] = row
        return row

    async def create_many(
        self, data: Sequence[msgspec.Struct], *, on_conflict: OnConflict = OnConflict.ERROR
    ) -> tuple[RowT, ...]:
        """Persist every payload in *data*, in order, whatever *on_conflict* says."""
        created = [
            await self.create(msgspec.convert(msgspec.to_builtins(item), WidgetCreate))
            for item in data
        ]
        return tuple(created)

    async def update(self, obj_id: Any, data: WidgetUpdate) -> RowT | None:
        row = self.storage.get(obj_id)
        if row is None:
            return None
        fields = {**msgspec.to_builtins(row), **msgspec.to_builtins(data)}
        updated = msgspec.convert(fields, self._row_type)
        self.storage[obj_id] = updated
        return updated

    async def delete(self, obj_id: Any) -> bool:
        return self.storage.pop(obj_id, None) is not None

    def _new_row(self, data: WidgetCreate) -> RowT:
        next_key = max((int(key) for key in self.storage), default=0) + 1
        payload = {self.id_attribute: next_key, "name": data.name}
        return msgspec.convert(payload, self._row_type)


ROW_A = 1
ROW_B = 2
ROW_COUNT = 3
SCOPE_A = '[["loom.scope.tenant","a"]]'
SCOPE_B = '[["loom.scope.tenant","b"]]'


class ScopedRepository(WritableRepository[AcmeCacheWidget]):
    """Writable double that reports the scope a test sets on it, counting the reads."""

    def __init__(self, rows: Sequence[AcmeCacheWidget]) -> None:
        super().__init__(rows, AcmeCacheWidget)
        self.scope = SCOPE_A
        self.reads = 0

    def cache_scope(self) -> str:
        self.reads += 1
        return self.scope


@cached
class CachedWidgetRepository(
    WritableRepository[AcmeCacheWidget], Readable[AcmeCacheWidget], Listable[AcmeCacheWidget]
):
    """Writable double marked ``@cached`` that declares two standard capabilities.

    Registered with ``repository_for(AcmeCacheWidget)`` by the test that needs it (see
    ``registered_repository``), so the registration module binds
    ``Readable[AcmeCacheWidget]`` and ``Listable[AcmeCacheWidget]`` beside the primary key.
    """

    def __init__(self, rows: Sequence[AcmeCacheWidget] = ()) -> None:
        super().__init__(rows, AcmeCacheWidget)


class SessionScopedWidgetRepository(SQLAlchemyRepository[AcmeCacheWidget, int]):
    """Run a cacheable SQL read and retain the sessions the decorator injects."""

    def __init__(self, manager: SessionManager, *, cursor_codec: CursorCodec) -> None:
        super().__init__(manager, AcmeCacheWidget, cursor_codec=cursor_codec)
        self.sessions_seen: list[AsyncSession] = []

    @cache_query(scope="list")
    @with_session_scope(write=False)
    async def names_with(self, session: AsyncSession, prefix: str) -> list[str]:
        self.sessions_seen.append(session)
        name = self._effective_sa_model.name
        rows = await session.scalars(select(name).where(name.startswith(prefix)))
        return list(rows)


class ParentRepository(CountingRepository[AcmeCacheWidget]):
    """Counting double for an entity whose reads depend on ``widget`` rows."""

    entity_name = "parent"
    depends_on = (f"{CountingRepository.entity_name}:parent_id",)


class RestrictedFilterRepository(CountingRepository[RowT], Generic[RowT]):
    """Repository double with an explicit filter allowlist.

    Filtering outside the allowlist raises, exactly as the SQLAlchemy query
    compiler does, so a caller cannot satisfy this double by catching the
    error and retrying.  The default allowlist leaves out every primary key;
    a test that wants the batched refill passes one that names it.
    """

    def __init__(
        self,
        rows: Sequence[RowT],
        row_type: type[RowT],
        allowed_filter_fields: frozenset[str] = frozenset({"name"}),
    ) -> None:
        super().__init__(rows, row_type)
        self.allowed_filter_fields = allowed_filter_fields

    async def list_with_query(
        self,
        query: QuerySpec,
        profile: str = "default",
    ) -> PageResult[RowT] | CursorResult[RowT]:
        for spec in query.filters.filters if query.filters else ():
            if spec.field.split(".")[0] not in self.allowed_filter_fields:
                raise UnsafeFilterError(spec.field)
        return await super().list_with_query(query, profile=profile)


class GatedRepository(CountingRepository[AcmeCacheWidget]):
    """Repository double whose reads block until the test opens the gate.

    Holding the reads inside the wrapper is what makes a stampede observable:
    several callers can be in flight for the same key at the same time, which
    a repository answering immediately never allows.

    Attributes:
        gate: Cleared at construction; every read waits on it.
        failure: Raised by the reads once the gate opens, when set.
        custom_calls: Number of ``find_names`` calls received.
        completed_calls: Number of reads that got past the gate, which tells a
            cancelled read apart from one that outlived its caller.
        caller_scoped_session: Reported by ``has_caller_scoped_session``, as a
            SQLAlchemy repository does inside a transaction.
    """

    def __init__(self, rows: Sequence[AcmeCacheWidget]) -> None:
        super().__init__(rows, AcmeCacheWidget)
        self.gate = asyncio.Event()
        self.failure: Exception | None = None
        self.custom_calls = 0
        self.completed_calls = 0
        self.caller_scoped_session = False

    def has_caller_scoped_session(self) -> bool:
        """Whether a read would run inside a session owned by the caller."""
        return self.caller_scoped_session

    async def get_by_id(self, obj_id: Any, profile: str = "default") -> AcmeCacheWidget | None:
        _ = profile
        self.get_by_id_calls += 1
        await self._pass_gate()
        return self.storage.get(obj_id)

    @cache_query(scope="list")
    async def find_names(self, prefix: str) -> list[str]:
        """Custom cached read, gated like ``get_by_id``."""
        self.custom_calls += 1
        await self._pass_gate()
        return [row.name for row in self.storage.values() if row.name.startswith(prefix)]

    async def _pass_gate(self) -> None:
        await self.gate.wait()
        if self.failure is not None:
            raise self.failure
        self.completed_calls += 1


class CachedEnv(NamedTuple, Generic[RowT]):
    """A cached repository together with the doubles it was built on."""

    repository: CountingRepository[RowT]
    backend: CountingCacheStore
    resolver: GenerationalDependencyResolver
    wrapper: CachedRepository[RowT, WidgetCreate, WidgetUpdate, Any]

    @classmethod
    def wrap(cls, repository: CountingRepository[RowT], config: CacheConfig) -> CachedEnv[RowT]:
        """Wrap the repository over a fresh counting backend."""
        backend = CountingCacheStore()
        resolver = GenerationalDependencyResolver(backend)
        wrapper: CachedRepository[RowT, WidgetCreate, WidgetUpdate, Any] = CachedRepository(
            repository, config=config, cache=backend, dependency_resolver=resolver
        )
        return cls(repository, backend, resolver, wrapper)

    def rewrap(
        self, repository: CountingRepository[RowT], config: CacheConfig
    ) -> CachedRepository[RowT, WidgetCreate, WidgetUpdate, Any]:
        """Wrap a second repository over the existing cache and generation counters."""
        return CachedRepository(
            repository, config=config, cache=self.backend, dependency_resolver=self.resolver
        )


class Stats(msgspec.Struct):
    """Aggregate returned by the cached custom reads under test."""

    total: int
    label: str


class CustomCallCountingRepository(CountingRepository[RowT], Generic[RowT]):
    """Repository double that counts its custom reads by method name.

    Attributes:
        custom_calls: Number of calls received per method name.
    """

    def __init__(self, rows: Sequence[RowT], row_type: type[RowT]) -> None:
        super().__init__(rows, row_type)
        self.custom_calls: Counter[str] = Counter()

    def reset_counters(self) -> None:
        """Zero the inherited counters and the custom read counters."""
        super().reset_counters()
        self.custom_calls.clear()


def codec_widgets() -> list[AcmeCacheWidget]:
    """Build fresh rows for the query codec scenarios."""
    return [make(AcmeCacheWidget, id=index, name=f"w{index}") for index in range(1, ROW_COUNT + 1)]


class CodecRepository(CustomCallCountingRepository[RowT], Generic[RowT]):
    """Repository double whose cached custom reads cover the codec grammar.

    Each read counts itself so a test can tell a cache hit from a second
    repository call, and returns a value derived from the stored rows so the
    assertions do not depend on a constant.
    """

    @cache_query(scope="list")
    async def stats(self) -> Stats:
        """Return one struct."""
        self.custom_calls["stats"] += 1
        return Stats(total=len(self.storage), label="all")

    @cache_query(scope="list")
    async def stats_list(self) -> list[Stats]:
        """Return a list of structs."""
        self.custom_calls["stats_list"] += 1
        return [
            Stats(total=index, label=str(self.key_of(row)))
            for index, row in enumerate(self.storage.values())
        ]

    @cache_query(scope="list")
    async def stats_tuple(self) -> tuple[Stats, ...]:
        """Return a tuple of structs, which builtins conversion flattens."""
        self.custom_calls["stats_tuple"] += 1
        return tuple(
            Stats(total=index, label=str(self.key_of(row)))
            for index, row in enumerate(self.storage.values())
        )

    @cache_query(scope="list")
    async def stats_for(self, label: str) -> Stats | None:
        """Return a struct for a known label, ``None`` otherwise."""
        self.custom_calls["stats_for"] += 1
        if label != "known":
            return None
        return Stats(total=len(self.storage), label=label)

    @cache_query(scope="list")
    async def total(self) -> int:
        """Return a scalar."""
        self.custom_calls["total"] += 1
        return len(self.storage)

    @cache_query(scope="list")
    async def newest(self) -> RowT:
        """Return the model itself, declared through the class type variable."""
        self.custom_calls["newest"] += 1
        return list(self.storage.values())[-1]

    @cache_query(scope="list")
    async def late_stats(self) -> LateStats:
        """Return a struct declared after this class, a real forward reference."""
        self.custom_calls["late_stats"] += 1
        return LateStats(count=len(self.storage))


class OutOfGrammarReadRepository(CodecRepository[RowT], Generic[RowT]):
    """:class:`CodecRepository` plus a cached read returning a mapping."""

    @cache_query(scope="list")
    async def out_of_grammar(self) -> dict[str, int]:
        """Return a mapping, which is outside the supported grammar."""
        return {"total": len(self.storage)}


class LateStats(msgspec.Struct):
    """Struct declared after the repository that returns it."""

    count: int


class DetailedStats(Stats):
    """Subclass of the declared return type, narrowed away by the codec."""

    source: str = "detail"


class EvolvedStats(msgspec.Struct):
    """Return type of a later deployment: one more required field.

    A payload written against :class:`Stats` cannot be decoded into it, which
    is what a cached entry looks like after a struct gains a field.
    """

    total: int
    label: str
    source: str


class LyingRepository(CodecRepository[RowT], Generic[RowT]):
    """Repository double whose cached reads contradict their annotations.

    One returns a value the declared struct cannot validate, the other a value
    that cannot be rendered as builtins at all.  Both lie on purpose, so the
    casts are the point rather than an oversight.
    """

    @cache_query(scope="list")
    async def wrong_shape(self) -> Stats:
        """Return a mapping that is missing a field of the declared struct."""
        self.custom_calls["wrong_shape"] += 1
        return cast(Stats, {"total": len(self.storage)})

    @cache_query(scope="list")
    async def unrenderable(self) -> Stats:
        """Return a value no builtins rendering can describe."""
        self.custom_calls["unrenderable"] += 1
        return cast(Stats, object())

    @cache_query(scope="list")
    async def narrowing(self) -> Stats:
        """Return a subclass of the declared struct."""
        self.custom_calls["narrowing"] += 1
        return DetailedStats(total=len(self.storage), label="detail")


class EvolvedRepository(CustomCallCountingRepository[RowT], Generic[RowT]):
    """Later deployment of :class:`CodecRepository`: ``stats`` gained a field.

    It keeps the entity name, the method name and the arguments of the older
    class, so it computes the same cache key and reads the payload the older
    one wrote.
    """

    @cache_query(scope="list")
    async def stats(self) -> EvolvedStats:
        """Return the struct of the later deployment."""
        self.custom_calls["stats"] += 1
        return EvolvedStats(total=len(self.storage), label="all", source="v2")


class UnmarkedOverrideRepository(OutOfGrammarReadRepository[RowT], Generic[RowT]):
    """Subclass that overrides cached reads and drops the ``@cache_query`` marker.

    The overridden reads are no longer cached, so the base class's codecs — and
    the refusal its annotations would earn — must not be registered for them.
    """

    async def stats(self) -> Stats:
        """Return the struct, uncached."""
        self.custom_calls["stats"] += 1
        return Stats(total=len(self.storage), label="override")

    async def out_of_grammar(self) -> dict[str, int]:
        """Return a mapping, uncached, so its annotation is not refused."""
        self.custom_calls["out_of_grammar"] += 1
        return {"total": len(self.storage)}


@asynccontextmanager
async def enlisted_write(
    store_type: StoreFactory = PhasedStore,
) -> AsyncIterator[PostCommitChannel]:
    """Run the block as a use case writing to the default store; yield the channel it settles into.

    Mirrors what the executor does around a use case: the store is enlisted
    with a ``store_type`` unit of work, and once it committed the actions
    queued on its channel move to the yielded one, which the test drains, or
    discards to stand for a rollback. A test may also enqueue on the yielded
    channel inside the block.
    """
    channel = PostCommitChannel()
    store = store_type(DEFAULT_STORE, Ledger(), None)
    coordinator = OrderedCommits({DEFAULT_STORE: Factory(store)})
    async with InvocationScope.open(coordinator) as scope:
        scope.post_commit = PostCommitChannel()
        async with scope.frame(Frame(DEFAULT_STORE)):
            yield channel
        await coordinator.finish(scope, None)
        scope.settle_post_commit(None)
        assert scope.actions_to_run is not None
        channel.adopt(scope.actions_to_run)


class PlainCodeWidgetRepository(
    WritableRepository[CodeWidget], Readable[CodeWidget], Listable[CodeWidget]
):
    """Unmarked double with the same capability keys as the cached one."""

    def __init__(self, rows: Sequence[CodeWidget] = ()) -> None:
        super().__init__(rows, CodeWidget)


class SpyBuilder:
    """Repository builder that keeps every instance it built."""

    def __init__(self) -> None:
        self.built: list[Any] = []

    def __call__(self, context: RepositoryBuildContext, /) -> Any:
        rows = [make(AcmeCacheWidget, id=1, name="one")] if context.model is AcmeCacheWidget else []
        repository = context.repository_type(rows)
        self.built.append(repository)
        return repository


@cached
class ReadOnlyWidgetRepository:
    """Marked double that only reads, so the wrapper would advertise writes it lacks."""

    def __init__(self, rows: Sequence[AcmeCacheWidget] = ()) -> None:
        self.rows = list(rows)

    async def get_by_id(self, obj_id: int, profile: str = "default") -> AcmeCacheWidget | None:
        return next((row for row in self.rows if row.id == obj_id), None)


_Key = tuple[int, int]


# Account 7 holds two rows, so the first key column alone repeats.
_KEYS: list[_Key] = [(7, 1), (7, 2), (8, 1)]


class AcmeCachedEntry(BaseModel):
    __tablename__ = "cached_composite_entries"

    account_id: int = ColumnField(primary_key=True)
    id: int = ColumnField(primary_key=True)
    rank: int = ColumnField()


class AcmeCreateEntry(Command, frozen=True):
    account_id: int
    id: int
    rank: int


class AcmePatchEntry(Command, frozen=True):
    rank: int


class _EntryRepository(SQLAlchemyRepository[AcmeCachedEntry, _Key]):
    @cache_query(scope="entity")
    async def rank_of(self, key: _Key) -> int:
        entry = await self.get_by_id(key)
        return -1 if entry is None else entry.rank


_Cached = CachedRepository[AcmeCachedEntry, AcmeCreateEntry, AcmePatchEntry, _Key]


class AcmeCompositeCacheEnv(NamedTuple):
    wrapper: _Cached
    backend: CountingCacheStore
    resolver: GenerationalDependencyResolver
    statements: list[str]


CALL_TTL = 100

QUERY_Q_KEY = (
    "call:{module}.{qualname}:v1:c6bff322703f305e86049da3de6e870b05f7e2986271a0544abaa16053656a18"
)
"""The key of a version-1 cached call whose bound arguments are ``query="q"``.

Format it with the ``module`` and ``qualname`` of the function. The digest is the
SHA-256 of ``["builtins.dict",[[["builtins.str","query"],["builtins.str","q"]]]]``:
every visited value is the pair ``[qualified type name, rendering]``, and a mapping
is a list of such pairs.
"""


class CallConfigFactory(Protocol):
    """Build a cache configuration with ``CALL_TTL`` and no jitter, then *overrides*."""

    def __call__(self, **overrides: Any) -> CacheConfig: ...


class ConfiguredCallsFactory(Protocol):
    """Build the configured ``@cache_call`` binder over *backend*."""

    def __call__(
        self,
        backend: CacheStore,
        *,
        config: CacheConfig | None = None,
        rng: random.Random | None = None,
    ) -> CachedCalls: ...


class GatewayFactory(Protocol):
    """Apply a one-alias configuration over *backend* and open its gateway."""

    def __call__(self, alias: str, backend: dict[str, Any] = ...) -> CacheGateway: ...


class RunsAndEntries(Protocol):
    """Call one cached coroutine once per argument, in order.

    Returns how many times the body ran and how many entries the backend holds.
    """

    async def __call__(self, *arguments: Any) -> tuple[int, int]: ...


class PairOutcomes(Protocol):
    """Measure separate cache entries and repeat hits for a pair of arguments.

    Returns the body runs and stored entries for three fresh caches: one
    with both arguments, one with the first twice, and one with the second
    twice. The repeat calls check that both arguments can be cached.
    """

    async def __call__(
        self, first: object, second: object
    ) -> tuple[tuple[int, int], tuple[int, int], tuple[int, int]]: ...


SEPARATE_AND_CACHED = ((2, 2), (1, 1), (1, 1))


class RaisingBackend(CountingCacheStore):
    """Backend whose writes fail the way a rejected serialization does.

    Its message deliberately spells neither ``key`` nor the key itself, so an
    assertion on the logged fields cannot be satisfied by the error's repr.
    """

    async def set_value(self, key: str, value: Any, ttl: int | None = None) -> None:
        raise CacheWriteError("the serializer refused the value")


class ReadOutageBackend(CountingCacheStore):
    """Backend whose reads fail the way an unreachable Redis does."""

    async def get_value(self, key: str, *, type: Any = None) -> Any:
        raise ConnectionError("redis is down")


class WriteOutageBackend(CountingCacheStore):
    """Backend that reads a miss and whose writes fail at the transport."""

    async def set_value(self, key: str, value: Any, ttl: int | None = None) -> None:
        raise ConnectionError("redis is down")


class ExplodingCodec:
    """Codec whose read path fails for a reason that is not a mismatch."""

    def encode(self, result: Any) -> EncodedResult:
        return EncodedResult(msgspec.to_builtins(result), result)

    def decode(self, payload: Any) -> Any:
        raise RuntimeError("the codec is broken")


class RecordingBackend:
    """Stand-in for the aiocache ``set`` method that records its call."""

    def __init__(self, failure: Exception | None = None) -> None:
        self.failure = failure
        self.calls: list[tuple[tuple[Any, ...], dict[str, Any]]] = []

    async def __call__(self, *args: Any, **kwargs: Any) -> bool:
        self.calls.append((args, kwargs))
        if self.failure is not None:
            raise self.failure
        return True


class AcmeVaultCustomer(BaseModel):
    """Row with an encrypted column."""

    __tablename__ = "vault_customers"

    id: int = ColumnField(primary_key=True)
    iban: str = EncryptedField()


class AcmeVaultInvoice(BaseModel):
    """Row related to one customer."""

    __tablename__ = "vault_invoices"

    id: int = ColumnField(primary_key=True)
    customer_id: int = ColumnField(foreign_key="vault_customers.id")
    customer: AcmeVaultCustomer | None = RelationField(
        foreign_key="customer_id",
        cardinality=Cardinality.MANY_TO_ONE,
        profiles=("with_customer",),
    )


class AcmeVaultRegion(BaseModel):
    """Row related to many customers."""

    __tablename__ = "vault_regions"

    id: int = ColumnField(primary_key=True)
    customers: list[AcmeVaultCustomer] = RelationField(
        foreign_key="region_id",
        cardinality=Cardinality.ONE_TO_MANY,
        profiles=("with_customers",),
    )


class AcmeVaultStatement(BaseModel):
    """Row projecting the encrypted column of customers."""

    __tablename__ = "vault_statements"

    id: int = ColumnField(primary_key=True)
    accounts: list[dict[str, Any]] = ProjectionField(
        loader=JoinFieldsLoader(model=lambda: AcmeVaultCustomer, value_columns=("id", "iban")),
        default=[],
    )


class AcmeVaultReceipt(BaseModel):
    """Row projecting only the plain columns of customers."""

    __tablename__ = "vault_receipts"

    id: int = ColumnField(primary_key=True)
    accounts: list[dict[str, Any]] = ProjectionField(
        loader=JoinFieldsLoader(model=AcmeVaultCustomer, value_columns=("id",)),
        default=[],
    )


class RowsRepository(WritableRepository[Any]):
    """Unmarked double over any model."""

    def __init__(self, model: type) -> None:
        super().__init__((), model)


@cached
class CachedRowsRepository(RowsRepository):
    """:class:`RowsRepository` marked ``@cached``."""


class AcmeVaultPage(msgspec.Struct):
    """A page of customers, so of their encrypted column."""

    items: list[AcmeVaultCustomer]


class PagedCustomerRepository(CachedRowsRepository):
    @cache_query()
    async def overdue(self) -> AcmeVaultPage:
        return AcmeVaultPage(items=[])
