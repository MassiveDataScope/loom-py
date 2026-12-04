"""Fixtures shared by the cache suites."""

from __future__ import annotations

import pytest

from loom.core.cache import CacheConfig
from loom.core.stores.catalog import DEFAULT_STORE
from loom.core.stores.repository import (
    RepositoryRegistrationModule,
)
from tests.unit.core._doubles import RepositoryRegistrationFactory

from ._doubles import (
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
