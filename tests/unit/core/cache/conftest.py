"""Fixtures shared by the cache suites."""

from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Any

import pytest
from sqlalchemy import event

from loom.core.cache import (
    CacheConfig,
    CachedRepository,
    GenerationalDependencyResolver,
)
from loom.core.cache.wiring import cache_module
from loom.core.di.container import LoomContainer
from loom.core.model.redaction import RedactedMap
from loom.core.stores.catalog import DEFAULT_STORE
from loom.core.stores.repository import (
    CursorCodec,
    RepositoryRegistrationModule,
)
from loom.stores.sqlalchemy.session_manager import SessionManager
from loom.testing import make
from tests.helpers.composition import MEMORY_BACKEND, SERIALIZED_BACKEND
from tests.unit.core._doubles import RepositoryRegistrationFactory
from tests.unit.core.conftest import SessionManagerFactory

from . import _doubles
from ._doubles import (
    _KEYS,
    CACHE_CONFIG,
    ROW_A,
    AcmeCachedEntry,
    AcmeCacheWidget,
    AcmeCompositeCacheEnv,
    AcmeCreateEntry,
    CachedEnv,
    CachedWidgetRepository,
    CodeWidget,
    CountingCacheStore,
    PlainCodeWidgetRepository,
    ScopedRepository,
    SessionScopedWidgetRepository,
    SpyBuilder,
    _Cached,
    _EntryRepository,
)


@pytest.fixture
def cache_config() -> CacheConfig:
    """Cache configuration with short, explicit TTLs."""
    return CACHE_CONFIG


@pytest.fixture
def scoped_repository() -> ScopedRepository:
    rows = [make(AcmeCacheWidget, id=ROW_A, name="a"), make(AcmeCacheWidget, id=2, name="b")]
    return ScopedRepository(rows)


@pytest.fixture
def scoped_cache(
    scoped_repository: ScopedRepository, cache_config: CacheConfig
) -> CachedEnv[AcmeCacheWidget]:
    return CachedEnv.wrap(scoped_repository, cache_config)


@pytest.fixture
async def cached_sql_widgets(
    sqlite_manager_for: SessionManagerFactory,
    cache_config: CacheConfig,
    ephemeral_cursor_codec: CursorCodec,
) -> tuple[SessionScopedWidgetRepository, CachedRepository[AcmeCacheWidget, Any, Any, int]]:
    manager = await sqlite_manager_for(AcmeCacheWidget)
    repository = SessionScopedWidgetRepository(manager, cursor_codec=ephemeral_cursor_codec)
    await repository.create({"id": 1, "name": "a"})
    backend = CountingCacheStore()
    wrapper = CachedRepository(
        repository,
        config=cache_config,
        cache=backend,
        dependency_resolver=GenerationalDependencyResolver(backend),
    )
    return repository, wrapper


@pytest.fixture
def builder() -> SpyBuilder:
    return SpyBuilder()


@pytest.fixture
def repository_module(
    request: pytest.FixtureRequest,
    builder: SpyBuilder,
    registered_repository: RepositoryRegistrationFactory,
) -> RepositoryRegistrationModule:
    repositories = getattr(
        request,
        "param",
        ((AcmeCacheWidget, CachedWidgetRepository), (CodeWidget, PlainCodeWidgetRepository)),
    )
    for model, repository_type in repositories:
        registered_repository(model, repository_type)
    return RepositoryRegistrationModule.for_store(
        models=(),
        explicit_models=tuple(model for model, _ in repositories),
        builder=builder,
        repository_type=object,
        store=DEFAULT_STORE,
    )


@pytest.fixture
def single_alias() -> CacheConfig:
    return make(CacheConfig, aiocache_config=RedactedMap({"default": dict(SERIALIZED_BACKEND)}))


@pytest.fixture
def incomplete_repository_container(
    repository_module: RepositoryRegistrationModule,
    single_alias: CacheConfig,
) -> LoomContainer:
    container = LoomContainer()
    repository_module(container)
    cache_module(single_alias)(container)
    return container


@pytest.fixture
def two_aliases() -> CacheConfig:
    return make(
        CacheConfig,
        aiocache_alias="data",
        counter_alias="counters",
        aiocache_config=RedactedMap(
            {"data": dict(SERIALIZED_BACKEND), "counters": dict(MEMORY_BACKEND)}
        ),
    )


@pytest.fixture
async def env(
    session_manager: SessionManager, cache_config: CacheConfig, ephemeral_cursor_codec: CursorCodec
) -> AsyncIterator[AcmeCompositeCacheEnv]:
    repository = _EntryRepository(
        session_manager=session_manager,
        model=AcmeCachedEntry,
        cursor_codec=ephemeral_cursor_codec,
    )
    await repository.create_many(
        [
            make(AcmeCreateEntry, account_id=account, id=ident, rank=ident)
            for account, ident in _KEYS
        ]
    )
    backend = CountingCacheStore()
    resolver = GenerationalDependencyResolver(backend)
    wrapper: _Cached = CachedRepository(
        repository, config=cache_config, cache=backend, dependency_resolver=resolver
    )
    statements: list[str] = []

    def _capture(
        conn: Any, cursor: Any, statement: str, parameters: Any, context: Any, executemany: bool
    ) -> None:
        statements.append(statement)

    sync_engine = session_manager.engine.sync_engine
    event.listen(sync_engine, "before_cursor_execute", _capture)
    yield AcmeCompositeCacheEnv(wrapper, backend, resolver, statements)
    event.remove(sync_engine, "before_cursor_execute", _capture)


@pytest.fixture
def codec_env(cache_config: CacheConfig) -> CachedEnv[AcmeCacheWidget]:
    """A cached repository over a double covering the codec grammar."""
    return CachedEnv.wrap(
        _doubles.CodecRepository(_doubles.codec_widgets(), AcmeCacheWidget), cache_config
    )


@pytest.fixture
def codec_repository(
    codec_env: CachedEnv[AcmeCacheWidget],
) -> _doubles.CodecRepository[AcmeCacheWidget]:
    """The repository double behind ``codec_env``."""
    repository = codec_env.repository
    assert isinstance(repository, _doubles.CodecRepository)
    return repository


@pytest.fixture
def lying_env(cache_config: CacheConfig) -> CachedEnv[AcmeCacheWidget]:
    return CachedEnv.wrap(
        _doubles.LyingRepository(_doubles.codec_widgets(), AcmeCacheWidget), cache_config
    )


@pytest.fixture
async def warm_env(codec_env: CachedEnv[AcmeCacheWidget]) -> CachedEnv[AcmeCacheWidget]:
    await codec_env.wrapper.stats()
    return codec_env


@pytest.fixture
def override_env(cache_config: CacheConfig) -> CachedEnv[AcmeCacheWidget]:
    repository = _doubles.UnmarkedOverrideRepository(_doubles.codec_widgets(), AcmeCacheWidget)
    return CachedEnv.wrap(repository, cache_config)


@pytest.fixture
def wrapped_repository(
    cache_config: CacheConfig,
) -> CachedRepository[_doubles.EntityOut, _doubles.CreateEntity, _doubles.UpdateEntity, int]:
    cache = _doubles._MemoryCacheStore()
    resolver = GenerationalDependencyResolver(cache)
    return CachedRepository(
        _doubles._FakeRepository(), config=cache_config, cache=cache, dependency_resolver=resolver
    )


@pytest.fixture
def write_env(cache_config: CacheConfig) -> CachedEnv[AcmeCacheWidget]:
    rows = [
        make(AcmeCacheWidget, id=ROW_A, name="a"),
        make(AcmeCacheWidget, id=_doubles.ROW_B, name="b"),
    ]
    return CachedEnv.wrap(_doubles.WritableRepository(rows, AcmeCacheWidget), cache_config)
