"""Fixtures shared by the cache suites."""

from __future__ import annotations

import pytest

from loom.core.cache import CacheConfig
from loom.core.cache.wiring import cache_module
from loom.core.di.container import LoomContainer
from loom.core.model.redaction import RedactedMap
from loom.core.stores.catalog import DEFAULT_STORE
from loom.core.stores.repository import RepositoryRegistrationModule
from loom.testing import make
from tests.unit.core._doubles import RepositoryRegistrationFactory

from ._doubles import (
    MEMORY_BACKEND,
    SERIALIZED_BACKEND,
    AcmeCacheWidget,
    CachedWidgetRepository,
    CodeWidget,
    PlainCodeWidgetRepository,
    SpyBuilder,
)


@pytest.fixture
def cache_config() -> CacheConfig:
    """Cache configuration with short, explicit TTLs."""
    return CacheConfig(enabled=True, default_ttl=100, default_list_ttl=50)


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
        build_registered_repository=builder,
        default_builder=builder.reject_default,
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
