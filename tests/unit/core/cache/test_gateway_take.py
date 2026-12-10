"""``CacheGateway.take`` hands a stored value to one caller and removes its key.

The same expectations run on every backend the gateway is deployed on: memory
(raw, serialised and bounded) through read-then-delete, and Redis through
``GETDEL``, exercised against ``fakeredis`` the way the repository integration
suite does.

Neither memory nor ``fakeredis`` suspends inside a command, so on their own they
would let a plain read-then-delete pass the concurrency case.  The
``memory-suspending`` backend carries a plugin that yields to the event loop
after each read, which is where a real network backend lets other callers in.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from typing import Any
from uuid import uuid4

import msgspec
import pytest
from aiocache.plugins import BasePlugin  # type: ignore[import-untyped]

from loom.core.cache import CacheConfig, CacheGateway
from loom.core.errors import BoundaryValidationError
from loom.core.model.redaction import RedactedMap
from tests.helpers.composition import MEMORY_BACKEND, SERIALIZED_BACKEND

fakeredis_async = pytest.importorskip("fakeredis.aioredis")

_CONCURRENT_TAKERS = 25

_FAKE_REDIS: dict[str, Any] = {
    "cache": "aiocache.RedisCache",
    "endpoint": "127.0.0.1",
    "port": 6379,
    "db": 0,
    "connection_pool_kwargs": {"connection_class": fakeredis_async.FakeConnection},
}


class SuspendAfterGet(BasePlugin):  # type: ignore[misc]
    """aiocache plugin that hands control to the event loop once a read returns."""

    async def post_get(self, *args: Any, **kwargs: Any) -> None:
        await asyncio.sleep(0)


_BACKENDS: dict[str, dict[str, Any]] = {
    "memory-raw": MEMORY_BACKEND,
    "memory-serialised": SERIALIZED_BACKEND,
    "memory-bounded": {**SERIALIZED_BACKEND, "max_size": 100},
    "memory-suspending": {
        **SERIALIZED_BACKEND,
        "plugins": [{"class": f"{__name__}.SuspendAfterGet"}],
    },
    "redis-serialised": {**_FAKE_REDIS, "serializer": SERIALIZED_BACKEND["serializer"]},
    "redis-json": _FAKE_REDIS,
}


class AcmeRefreshGrant(msgspec.Struct):
    """Single-use payload, the shape a refresh token is stored as."""

    subject: str


@pytest.fixture(params=sorted(_BACKENDS))
async def gateway(request: pytest.FixtureRequest) -> AsyncIterator[CacheGateway]:
    """Gateway over one backend kind, in a namespace no other test shares."""
    alias = f"take-{request.param}"
    backend = {**_BACKENDS[request.param], "namespace": f"take-{uuid4().hex}"}
    CacheGateway.apply_config(
        CacheConfig(aiocache_alias=alias, aiocache_config=RedactedMap({alias: backend}))
    )
    gateway = CacheGateway(alias=alias)
    yield gateway
    await gateway.clear()
    await gateway.close()


class TestTake:
    async def test_a_stored_value_is_returned(self, gateway: CacheGateway) -> None:
        await gateway.set_value("k", {"subject": "ana"})

        value = await gateway.take("k")

        assert value == {"subject": "ana"}

    async def test_the_key_is_gone_afterwards(self, gateway: CacheGateway) -> None:
        await gateway.set_value("k", {"subject": "ana"})

        await gateway.take("k")

        assert await gateway.exists("k") is False

    async def test_a_second_take_returns_none(self, gateway: CacheGateway) -> None:
        await gateway.set_value("k", {"subject": "ana"})
        await gateway.take("k")

        value = await gateway.take("k")

        assert value is None

    async def test_a_missing_key_returns_none(self, gateway: CacheGateway) -> None:
        value = await gateway.take("missing", type=AcmeRefreshGrant)

        assert value is None

    async def test_the_value_is_converted_to_the_requested_type(
        self, gateway: CacheGateway
    ) -> None:
        await gateway.set_value("k", {"subject": "ana"})

        value = await gateway.take("k", type=AcmeRefreshGrant)

        assert value == AcmeRefreshGrant(subject="ana")

    async def test_a_value_of_another_shape_raises(self, gateway: CacheGateway) -> None:
        await gateway.set_value("k", {"unexpected": 1})

        with pytest.raises(BoundaryValidationError):
            await gateway.take("k", type=AcmeRefreshGrant)

    async def test_a_value_of_another_shape_is_consumed_all_the_same(
        self, gateway: CacheGateway
    ) -> None:
        await gateway.set_value("k", {"unexpected": 1})
        with pytest.raises(BoundaryValidationError):
            await gateway.take("k", type=AcmeRefreshGrant)

        exists = await gateway.exists("k")

        assert exists is False

    async def test_a_key_with_a_ttl_is_taken_once(self, gateway: CacheGateway) -> None:
        await gateway.set_value("k", {"subject": "ana"}, ttl=60)
        await gateway.take("k")

        value = await gateway.take("k")

        assert value is None

    async def test_only_one_of_many_concurrent_takers_gets_the_value(
        self, gateway: CacheGateway
    ) -> None:
        await gateway.set_value("k", {"subject": "ana"})

        taken = await asyncio.gather(*(gateway.take("k") for _ in range(_CONCURRENT_TAKERS)))

        assert taken.count({"subject": "ana"}) == 1
        assert taken.count(None) == _CONCURRENT_TAKERS - 1

    async def test_another_key_in_the_namespace_is_left_alone(self, gateway: CacheGateway) -> None:
        await gateway.set_value("k", {"subject": "ana"})
        await gateway.set_value("other", {"subject": "luis"})

        await gateway.take("k")

        assert await gateway.get_value("other") == {"subject": "luis"}
