"""Fixtures shared by the cache suites."""

from __future__ import annotations

import logging
import random
from collections.abc import AsyncIterator, Iterator
from typing import Any

import pytest
from sqlalchemy import event

from loom.core.cache import (
    CacheConfig,
    CachedCalls,
    CachedRepository,
    CacheGateway,
    CacheStore,
    GenerationalDependencyResolver,
)
from loom.core.cache._single_flight import SingleFlight
from loom.core.cache.calls import _ConfiguredCalls
from loom.core.cache.decorators import cache_call
from loom.core.cache.wiring import CacheRegistration
from loom.core.di.container import LoomContainer
from loom.core.model.redaction import RedactedMap
from loom.core.stores.catalog import DEFAULT_STORE
from loom.core.stores.repository import (
    CursorCodec,
    RepositoryDecorator,
    RepositoryRegistrationModule,
)
from loom.stores.sqlalchemy.session_manager import SessionManager
from loom.testing import make
from tests.helpers.composition import MEMORY_BACKEND, SERIALIZED_BACKEND
from tests.helpers.loggers import CapturedLog
from tests.unit.core._doubles import RepositoryRegistrationFactory
from tests.unit.core.conftest import SessionManagerFactory

from . import _doubles
from ._doubles import (
    _KEYS,
    CACHE_CONFIG,
    CALL_TTL,
    ROW_A,
    AcmeCachedEntry,
    AcmeCacheWidget,
    AcmeCompositeCacheEnv,
    AcmeCreateEntry,
    CachedEnv,
    CachedWidgetRepository,
    CallConfigFactory,
    CodeWidget,
    ConfiguredCallsFactory,
    CountingCacheStore,
    GatewayFactory,
    PairOutcomes,
    PlainCodeWidgetRepository,
    RunsAndEntries,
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
def capture_wiring_warnings(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.WARNING, logger="loom.core.cache.wiring")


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
    CacheRegistration(single_alias)(container)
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


@pytest.fixture
def named_aliases() -> CacheConfig:
    """The documented example: a data alias and a counter alias, neither named ``default``."""
    return make(
        CacheConfig,
        aiocache_alias="cache",
        counter_alias="counters",
        aiocache_config=RedactedMap(
            {"cache": dict(MEMORY_BACKEND), "counters": dict(MEMORY_BACKEND)}
        ),
    )


@pytest.fixture
def open_gateway() -> GatewayFactory:
    """Factory opening a gateway on an alias of its own, serialized as a deployment's is."""

    def build(alias: str, backend: dict[str, Any] = SERIALIZED_BACKEND) -> CacheGateway:
        CacheGateway.apply_config(
            make(CacheConfig, aiocache_alias=alias, aiocache_config=RedactedMap({alias: backend}))
        )
        return CacheGateway(alias=alias)

    return build


@pytest.fixture
def booted_calls(single_alias: CacheConfig) -> CachedCalls:
    """The binder a booted container hands to a ``kind: python`` factory."""
    container = LoomContainer()
    CacheRegistration(single_alias)(container)
    return CachedCalls.of(container)


@pytest.fixture
def call_config() -> CallConfigFactory:
    """Factory of cache configurations with an explicit TTL and no jitter by default."""

    def build(**overrides: Any) -> CacheConfig:
        return make(CacheConfig, **{"default_ttl": CALL_TTL, "ttl_jitter": 0.0, **overrides})

    return build


@pytest.fixture
def configured_calls(call_config: CallConfigFactory) -> ConfiguredCallsFactory:
    """Factory of the configured ``@cache_call`` binder over a backend."""

    def build(
        backend: CacheStore,
        *,
        config: CacheConfig | None = None,
        rng: random.Random | None = None,
    ) -> CachedCalls:
        return _ConfiguredCalls(
            config or call_config(), backend, SingleFlight(), rng or random.Random()
        )

    return build


@pytest.fixture
def runs_and_entries(configured_calls: ConfiguredCallsFactory) -> RunsAndEntries:
    """Factory calling one cached coroutine once per argument over a fresh backend."""

    async def run(*arguments: Any) -> tuple[int, int]:
        runs = 0

        @cache_call()
        async def fetch(argument: Any) -> str:
            nonlocal runs
            runs += 1
            return "fetched"

        backend = CountingCacheStore()
        wrapped = configured_calls(backend).wrap(fetch)
        for argument in arguments:
            await wrapped(argument)
        return runs, len(backend.data)

    return run


@pytest.fixture
def pair_outcomes(runs_and_entries: RunsAndEntries) -> PairOutcomes:
    async def measure(
        first: object, second: object
    ) -> tuple[tuple[int, int], tuple[int, int], tuple[int, int]]:
        return (
            await runs_and_entries(first, second),
            await runs_and_entries(first, first),
            await runs_and_entries(second, second),
        )

    return measure


@pytest.fixture
def call_warnings(caplog: pytest.LogCaptureFixture) -> CapturedLog:
    """The log of a test, capturing the warnings the calls module emits."""
    caplog.set_level(logging.WARNING, logger="loom.core.cache.calls")
    return CapturedLog(caplog)


@pytest.fixture
def restore_global_random() -> Iterator[None]:
    """Give the process-wide generator back the state the test found it in."""
    state = random.getstate()
    try:
        yield
    finally:
        random.setstate(state)


@pytest.fixture(params=["enabled", "disabled"])
def repository_decorator(
    request: pytest.FixtureRequest, single_alias: CacheConfig
) -> RepositoryDecorator:
    """What the cache module binds, section enabled or not; ``by-hand`` builds the wrapper."""
    if request.param == "by-hand":
        backend = CountingCacheStore()
        return lambda repository: CachedRepository(
            repository,
            config=single_alias,
            cache=backend,
            dependency_resolver=GenerationalDependencyResolver(backend),
        )
    container = LoomContainer()
    CacheRegistration(single_alias if request.param == "enabled" else None)(container)
    return container.resolve(RepositoryDecorator)
