"""Fixtures shared by the cache suites."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

import pytest

from loom.core.cache import CacheConfig
from loom.core.cache.decorators import cached
from loom.core.stores.catalog import DEFAULT_STORE
from loom.core.stores.repository import (
    RepositoryBuildContext,
    RepositoryRegistration,
    RepositoryRegistrationModule,
)
from loom.core.stores.repository.capabilities import Listable, Readable
from loom.testing import make
from tests.unit.core.conftest import RepositoryRegistrationFactory

from ._doubles import AcmeCacheWidget, CachedWidgetRepository, CodeWidget, WritableRepository


@pytest.fixture
def cache_config() -> CacheConfig:
    """Cache configuration with short, explicit TTLs."""
    return CacheConfig(enabled=True, default_ttl=100, default_list_ttl=50)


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

    def __call__(
        self, context: RepositoryBuildContext, registration: RepositoryRegistration
    ) -> Any:
        rows = (
            [make(AcmeCacheWidget, id=1, name="one")]
            if registration.model is AcmeCacheWidget
            else []
        )
        repository = registration.repository_type(rows)
        self.built.append(repository)
        return repository

    def reject_default(self, context: RepositoryBuildContext) -> Any:
        raise AssertionError(f"Expected an explicit repository for {context.model.__name__}")


@cached
class ReadOnlyWidgetRepository:
    """Marked double that only reads, so the wrapper would advertise writes it lacks."""

    def __init__(self, rows: Sequence[AcmeCacheWidget] = ()) -> None:
        self.rows = list(rows)

    async def get_by_id(self, obj_id: int, profile: str = "default") -> AcmeCacheWidget | None:
        return next((row for row in self.rows if row.id == obj_id), None)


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
