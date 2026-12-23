"""``bootstrap_worker`` wires the ``cache:`` section (AC5 of spec 009).

A worker whose YAML carries ``database:`` and ``cache:`` serves the marked
model through :class:`~loom.core.cache.CachedRepository`; without the section
the same model resolves to its bare repository.
"""

from __future__ import annotations

from loom.core.cache import CachedRepository
from tests.helpers.composition import SERIALIZED_BACKEND
from tests.unit.celery_bootstrap.conftest import CacheBootstrap
from tests.unit.celery_bootstrap.doubles import CachedWorkerModel, CachedWorkerRepository


class TestBootstrapCache:
    def test_the_marked_model_is_served_wrapped_with_the_section(
        self, cache_bootstrap: CacheBootstrap
    ) -> None:
        result = cache_bootstrap(
            {"cache": {"aiocache_config": {"default": dict(SERIALIZED_BACKEND)}}}
        )

        assert isinstance(result.container.resolve_repo(CachedWorkerModel), CachedRepository)

    def test_the_marked_model_is_served_bare_without_the_section(
        self, cache_bootstrap: CacheBootstrap
    ) -> None:
        result = cache_bootstrap({})

        assert isinstance(result.container.resolve_repo(CachedWorkerModel), CachedWorkerRepository)
