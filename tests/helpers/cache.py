"""Observable in-memory cache backend for application lifecycle tests."""

from __future__ import annotations

from typing import ClassVar

from aiocache import SimpleMemoryCache


class ClosingMemoryCache(SimpleMemoryCache):
    """Record closure of each configured backend instance.

    ``instances`` is class state shared across tests: read it only through the
    ``closing_caches`` fixture, which empties it before and after each test.
    """

    instances: ClassVar[list[ClosingMemoryCache]] = []

    def __init__(self, **kwargs: object) -> None:
        super().__init__(**kwargs)
        self.close_calls = 0
        self.instances.append(self)

    async def close(self, *args: object, **kwargs: object) -> None:
        self.close_calls += 1
        await super().close(*args, **kwargs)


CLOSING_MEMORY_CACHE = f"{ClosingMemoryCache.__module__}.{ClosingMemoryCache.__qualname__}"
"""The ``aiocache_config`` ``cache`` path that builds a :class:`ClosingMemoryCache`."""
