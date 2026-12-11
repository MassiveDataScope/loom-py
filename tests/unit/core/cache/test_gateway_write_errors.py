"""A cache write that cannot be serialised fails loud and stores nothing (AC6)."""

from __future__ import annotations

import pytest
from aiocache import caches

from loom.core.cache import CacheWriteError
from tests.helpers.composition import MEMORY_BACKEND, SERIALIZED_BACKEND

from ._doubles import GatewayFactory, RecordingBackend


class TestSerializedBackend:
    async def test_a_value_the_serializer_rejects_raises_and_stores_nothing(
        self, open_gateway: GatewayFactory
    ) -> None:
        gateway = open_gateway("serialised", SERIALIZED_BACKEND)

        with pytest.raises(CacheWriteError, match=r"'k'.*object"):
            await gateway.set_value("k", object())

        assert await gateway.get_value("k") is None

    async def test_one_rejected_pair_stores_none_of_the_batch(
        self, open_gateway: GatewayFactory
    ) -> None:
        gateway = open_gateway("serialised", SERIALIZED_BACKEND)

        with pytest.raises(CacheWriteError, match=r"'bad'"):
            await gateway.multi_set_values([("a", 1), ("b", 2), ("bad", object())])

        assert await gateway.multi_get_values(["a", "b", "bad"]) == [None, None, None]

    async def test_a_backend_failure_propagates_unwrapped(
        self, monkeypatch: pytest.MonkeyPatch, open_gateway: GatewayFactory
    ) -> None:
        gateway = open_gateway("serialised", SERIALIZED_BACKEND)
        backend = RecordingBackend(ValueError("backend down"))
        monkeypatch.setattr(caches.get("serialised"), "set", backend)

        with pytest.raises(ValueError, match="backend down") as info:
            await gateway.set_value("k", {"fine": 1})

        assert not isinstance(info.value, CacheWriteError)


class TestRawBackend:
    async def test_a_raw_alias_stores_the_object_itself(self, open_gateway: GatewayFactory) -> None:
        gateway = open_gateway("raw", MEMORY_BACKEND)
        value = object()

        await gateway.set_value("k", value)

        assert await gateway.get_value("k") is value

    async def test_a_raw_alias_calls_the_backend_without_a_dumps_fn(
        self, monkeypatch: pytest.MonkeyPatch, open_gateway: GatewayFactory
    ) -> None:
        gateway = open_gateway("raw", MEMORY_BACKEND)
        backend = RecordingBackend()
        monkeypatch.setattr(caches.get("raw"), "set", backend)
        value = object()

        await gateway.set_value("k", value, ttl=7)

        assert backend.calls == [(("k", value), {"ttl": 7})]
