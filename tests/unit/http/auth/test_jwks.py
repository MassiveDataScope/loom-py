"""``jwks_url``: verifying with the keys an identity provider publishes and rotates."""

from __future__ import annotations

import asyncio
import threading
from typing import Any

import jwt as pyjwt
import pytest

from loom.core.config.errors import ConfigError
from loom.http.auth._jwks import (
    COOLDOWN_SECONDS,
    EXPIRY_SECONDS,
    REFRESH_SECONDS,
    RemoteKeySet,
)
from loom.http.auth._jwt import JwtAuthenticator
from loom.http.auth.config import JwtAuthConfig
from loom.http.auth.errors import AuthenticationUnavailable
from loom.http.auth.keys import JwtAlgorithm
from tests.unit.http.auth.doubles import Bearer, KeyMaterial
from tests.unit.http.doubles import SignToken

_URL = "https://idp.example.com/.well-known/jwks.json"

_OLD = KeyMaterial.rsa()
_NEW = KeyMaterial.rsa()


class SteppedClock:
    """Seconds that move only when a test says so."""

    def __init__(self) -> None:
        self._now = 0.0

    def __call__(self) -> float:
        return self._now

    def advance(self, seconds: float) -> None:
        self._now += seconds


class Provider:
    """An identity provider's key set: the keys it publishes now, or an outage."""

    def __init__(self) -> None:
        self.keys: list[dict[str, Any]] = []
        self.is_down = False
        self.reads = 0
        self.answers = threading.Event()
        self.answers.set()

    def publish(self, **keys: KeyMaterial) -> None:
        self.keys = [{**key.public_jwk, "kid": kid} for kid, key in keys.items()]

    def fetch_data(self, _client: object) -> dict[str, Any]:
        self.answers.wait(5)
        self.reads += 1
        if self.is_down:
            raise pyjwt.PyJWKClientConnectionError("connection refused")
        return {"keys": self.keys}


@pytest.fixture
def provider(monkeypatch: pytest.MonkeyPatch) -> Provider:
    provider = Provider()
    provider.publish(old=_OLD)
    monkeypatch.setattr(pyjwt.PyJWKClient, "fetch_data", lambda client: provider.fetch_data(client))
    return provider


@pytest.fixture
def clock() -> SteppedClock:
    return SteppedClock()


@pytest.fixture
def keys(provider: Provider, clock: SteppedClock) -> RemoteKeySet:
    return RemoteKeySet(_URL, (JwtAlgorithm.RS256,), clock=clock)


async def test_a_token_signed_with_a_published_key_names_its_caller(
    provider: Provider, sign: SignToken, bearer: Bearer
) -> None:
    config = JwtAuthConfig(jwks_url=_URL, algorithms=(JwtAlgorithm.RS256,))
    token = sign(_OLD.private_key, "RS256", headers={"kid": "old"}, sub="ada")

    identity = await JwtAuthenticator(config).authenticate(bearer(token))

    assert getattr(identity, "subject", None) == "ada"


class TestReads:
    async def test_the_keys_are_read_once_while_they_are_fresh(
        self, keys: RemoteKeySet, provider: Provider, clock: SteppedClock
    ) -> None:
        await keys.pick("old")
        clock.advance(REFRESH_SECONDS - 1)

        assert (await keys.pick("old") is not None, provider.reads) == (True, 1)

    async def test_concurrent_tokens_share_one_read(
        self, keys: RemoteKeySet, provider: Provider
    ) -> None:
        picked = await asyncio.gather(*(keys.pick("old") for _ in range(5)))

        assert (None in picked, provider.reads) == (False, 1)

    async def test_a_caller_that_leaves_does_not_lose_the_read(
        self, keys: RemoteKeySet, provider: Provider
    ) -> None:
        provider.answers.clear()
        leaving = asyncio.create_task(keys.pick("old"))
        await asyncio.sleep(0)
        waiting = asyncio.create_task(keys.pick("old"))
        await asyncio.sleep(0)
        leaving.cancel()
        provider.answers.set()

        assert (await waiting is not None, provider.reads) == (True, 1)


class TestRotation:
    async def test_a_new_key_is_read_when_a_token_names_it(
        self, keys: RemoteKeySet, provider: Provider, clock: SteppedClock
    ) -> None:
        await keys.pick("old")
        provider.publish(old=_OLD, new=_NEW)
        clock.advance(COOLDOWN_SECONDS)

        assert await keys.pick("new") is not None

    async def test_invented_key_ids_do_not_flood_the_provider(
        self, keys: RemoteKeySet, provider: Provider
    ) -> None:
        await keys.pick("old")

        picked = [await keys.pick(f"invented-{number}") for number in range(5)]

        assert (picked, provider.reads) == ([None] * 5, 1)

    async def test_a_withdrawn_key_stops_verifying_at_the_next_refresh(
        self, keys: RemoteKeySet, provider: Provider, clock: SteppedClock
    ) -> None:
        await keys.pick("old")
        provider.publish(new=_NEW)
        clock.advance(REFRESH_SECONDS)

        assert await keys.pick("old") is None


class TestOutage:
    async def test_the_keys_in_memory_verify_until_they_expire(
        self, keys: RemoteKeySet, provider: Provider, clock: SteppedClock
    ) -> None:
        await keys.pick("old")
        provider.is_down = True
        clock.advance(EXPIRY_SECONDS - 1)
        assert await keys.pick("old") is not None

        clock.advance(1)
        with pytest.raises(AuthenticationUnavailable):
            await keys.pick("old")

    async def test_an_unknown_key_cannot_be_judged(
        self, keys: RemoteKeySet, provider: Provider, clock: SteppedClock
    ) -> None:
        await keys.pick("old")
        provider.is_down = True
        clock.advance(COOLDOWN_SECONDS)

        with pytest.raises(AuthenticationUnavailable):
            await keys.pick("new")

    async def test_the_provider_is_tried_again_after_the_cooldown(
        self, keys: RemoteKeySet, provider: Provider, clock: SteppedClock
    ) -> None:
        provider.is_down = True
        with pytest.raises(AuthenticationUnavailable):
            await keys.pick("old")
        provider.is_down = False
        clock.advance(COOLDOWN_SECONDS)

        assert await keys.pick("old") is not None


class TestPublishedKeys:
    async def test_a_key_that_fits_no_algorithm_is_skipped(
        self, keys: RemoteKeySet, provider: Provider
    ) -> None:
        provider.publish(old=_OLD, ed=KeyMaterial.ed25519(), short=KeyMaterial.rsa(1024))
        provider.keys.append({"kty": "oct", "kid": "shared", "k": "c2VjcmV0"})

        picked = {kid: await keys.pick(kid) for kid in ("old", "ed", "short", "shared")}

        assert [kid for kid, key in picked.items() if key is not None] == ["old"]

    async def test_a_key_set_without_a_usable_key_is_an_outage(
        self, keys: RemoteKeySet, provider: Provider
    ) -> None:
        provider.publish(ed=KeyMaterial.ed25519())

        with pytest.raises(AuthenticationUnavailable):
            await keys.pick("ed")


class TestSettings:
    @pytest.mark.parametrize(
        ("settings", "match"),
        [
            ({"jwks_url": "http://idp.example.com/jwks"}, "must be an https URL"),
            ({"jwks_url": "https://"}, "must be an https URL"),
            ({"algorithms": ()}, "non-empty 'algorithms'"),
            ({"algorithms": (JwtAlgorithm.HS256,)}, "'HS256' needs 'secret', not 'jwks_url'"),
            ({"public_keys": {"k1": "pem"}}, "exactly one of"),
        ],
        ids=["plain-http", "no-host", "no-algorithms", "symmetric", "two-key-sources"],
    )
    def test_an_unsafe_setting_is_refused(self, settings: dict[str, Any], match: str) -> None:
        with pytest.raises(ConfigError, match=match):
            JwtAuthConfig(**{"jwks_url": _URL, "algorithms": (JwtAlgorithm.RS256,), **settings})
