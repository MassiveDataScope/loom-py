"""Composition of the ``cache:`` section into a container module.

The decorator declares (``@cached``), the composition root binds: the module
built here registers the gateways and the
:class:`~loom.core.stores.repository.registration.RepositoryDecorator` that wraps a
marked repository in :class:`~loom.core.cache.repository.CachedRepository`
when the registration module builds it.  The same module binds the
:class:`~loom.core.cache.calls.CachedCalls` that turns a ``@cache_call``
coroutine into a cached one, for code that is not a repository.  Without the
section both only announce, at boot, what runs uncached.
"""

from __future__ import annotations

import logging
import random
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Any

from loom.core.cache._single_flight import SingleFlight
from loom.core.cache.abc.config import CacheConfig
from loom.core.cache.calls import CachedCalls, _ConfiguredCalls, _UnconfiguredCalls
from loom.core.cache.decorators import declares_cache_policy
from loom.core.cache.dependency import GenerationalDependencyResolver
from loom.core.cache.event import CacheEvent, CacheKey
from loom.core.cache.gateway import CacheGateway
from loom.core.cache.repository import CachedRepository, _WrappedRepository
from loom.core.config import ConfigContext, ConfigSection
from loom.core.di.container import LoomContainer
from loom.core.di.errors import describe_key
from loom.core.stores.repository.registration import RepositoryDecorator


@dataclass(frozen=True)
class CacheGateways:
    """The data and counter gateways a deployment opened.

    Shutdown is the only consumer: closing the composed application (the REST
    lifespan, a worker's shutdown signals) closes each member of
    :meth:`distinct`.

    Attributes:
        data: Gateway over ``config.aiocache_alias``.
        counters: Gateway over ``config.effective_counter_alias``; the very
            same object as ``data`` when the aliases coincide.
    """

    data: CacheGateway
    counters: CacheGateway

    def named(self) -> Iterator[tuple[str, CacheGateway]]:
        """Yield each gateway once with its name, ``data`` then ``counters``."""
        yield "data", self.data
        if self.counters is not self.data:
            yield "counters", self.counters

    def distinct(self) -> Iterator[CacheGateway]:
        """Yield each gateway once, so a shutdown closes an alias only once."""
        for _, gateway in self.named():
            yield gateway


@dataclass(frozen=True)
class _CacheSlot:
    """A container key the cache module binds unless a deployment bound its own.

    Attributes:
        key: The key claimed.
    """

    key: object

    def claim(self, container: LoomContainer, instance: object) -> None:
        """Bind *instance* under :attr:`key`, or log the binding kept there."""
        existing = container.resolve_or_none(self.key)
        if existing is not None:
            logging.getLogger(__name__).warning(
                CacheEvent.BINDING_KEPT,
                extra={
                    CacheKey.SLOT: describe_key(self.key),
                    CacheKey.KEPT_BINDING: type(existing).__qualname__,
                },
            )
            return
        container.register_instance(self.key, instance)


_CALLS_SLOT = _CacheSlot(CachedCalls)
_DECORATOR_SLOT = _CacheSlot(RepositoryDecorator)


class CacheRegistration:
    """Install the cache bindings requested by a decoded ``cache:`` section.

    An absent or disabled section installs a pass-through binder and repository
    decorator that announce marked calls and repositories. Either path keeps
    any binder or decorator already registered by the deployment.

    The aiocache registry is updated only when an enabled registration runs
    against a container.
    """

    def __init__(self, config: CacheConfig | None) -> None:
        self._config = config

    @classmethod
    def from_context(cls, ctx: ConfigContext) -> CacheRegistration:
        """Decode the optional cache section before container registration."""
        return cls(ctx.section_optional(ConfigSection.CACHE, CacheConfig))

    def __call__(self, container: LoomContainer) -> None:
        """Register the gateways and wrappers, or the announcing pass-throughs.

        The enabled path applies the aiocache configuration before opening
        either gateway and shares the counter resolver with cached repositories.
        """
        config = self._config
        if config is None or not config.enabled:
            _CALLS_SLOT.claim(container, _UnconfiguredCalls())
            _DECORATOR_SLOT.claim(container, _announce_uncached)
            return

        CacheGateway.apply_config(config)
        data = CacheGateway(alias=config.aiocache_alias)
        counters = (
            data
            if config.effective_counter_alias == config.aiocache_alias
            else CacheGateway(alias=config.effective_counter_alias)
        )
        resolver = GenerationalDependencyResolver(counters)

        def decorate(repository: Any) -> Any:
            already_wrapped = isinstance(repository, CachedRepository)
            if already_wrapped or not declares_cache_policy(type(repository)):
                return repository
            return CachedRepository(
                repository,
                config=config,
                cache=data,
                dependency_resolver=resolver,
            )

        container.register_instance(CacheConfig, config)
        container.register_instance(CacheGateway, data)
        container.register_instance(GenerationalDependencyResolver, resolver)
        container.register_instance(CacheGateways, CacheGateways(data=data, counters=counters))
        flight = SingleFlight(_ConfiguredCalls._log_abandoned_call)
        _CALLS_SLOT.claim(container, _ConfiguredCalls(config, data, flight, random.Random()))  # noqa: S311
        _DECORATOR_SLOT.claim(container, decorate)


def _announce_uncached(repository: Any) -> Any:
    """Return *repository* unchanged, warning once when its class is marked ``@cached``.

    Once per model follows from the registration module, which runs the
    decorator a single time per model per container.

    Raises:
        ConfigError: If a ``@cached`` repository reaches an encrypted column.
    """
    if declares_cache_policy(type(repository)):
        _WrappedRepository(repository).require_no_encrypted_reach()
        logging.getLogger(__name__).warning(
            CacheEvent.REPOSITORY_NOT_CONFIGURED,
            extra={CacheKey.REPOSITORY: type(repository).__qualname__},
        )
    return repository
