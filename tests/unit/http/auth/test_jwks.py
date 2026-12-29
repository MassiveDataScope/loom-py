"""``jwks_url``: verifying with the keys an identity provider publishes and rotates."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from typing import Any

import jwt as pyjwt
import pytest

from loom.core.config.errors import ConfigError
from loom.http.auth._jwks import RemoteKeySet
from loom.http.auth._jwt import JwtAuthenticator
from loom.http.auth.config import JwtAuthConfig
from loom.http.auth.errors import AuthenticationUnavailable
from loom.http.auth.keys import JwtAlgorithm
from loom.http.event import HttpEvent
from tests.unit.http.auth.doubles import Bearer, KeyMaterial
from tests.unit.http.doubles import SignToken

type MinutesPass = Callable[[int], None]

_URL = "https://idp.example.com/.well-known/jwks.json"

_OLD = KeyMaterial.rsa()
_NEW = KeyMaterial.rsa()


class Provider:
    """An identity provider's key set: the keys it publishes now, or an outage."""

    def __init__(self) -> None:
        self.keys: list[dict[str, Any]] = []
        self.is_down = False
        self.reads = 0

    def publish(self, **keys: KeyMaterial) -> None:
        self.keys = [{**key.public_jwk, "kid": kid} for kid, key in keys.items()]

    def fetch_data(self) -> dict[str, Any]:
        self.reads += 1
        if self.is_down:
            raise pyjwt.PyJWKClientConnectionError("connection refused")
        return {"keys": self.keys}


@pytest.fixture
def provider(monkeypatch: pytest.MonkeyPatch) -> Provider:
    provider = Provider()
    provider.publish(old=_OLD)
    monkeypatch.setattr(pyjwt.PyJWKClient, "fetch_data", provider.fetch_data)
    return provider


@pytest.fixture
def keys(provider: Provider, minutes_pass: MinutesPass) -> RemoteKeySet:
    """The keys of :func:`provider`, read by a clock only ``minutes_pass`` moves."""
    del minutes_pass
    return RemoteKeySet(_URL, (JwtAlgorithm.RS256,))


async def test_a_token_signed_with_a_published_key_names_its_caller(
    provider: Provider, sign: SignToken, bearer: Bearer
) -> None:
    config = JwtAuthConfig(jwks_url=_URL, algorithms=(JwtAlgorithm.RS256,))
    token = sign(_OLD.private_key, "RS256", headers={"kid": "old"}, sub="ada")

    identity = await JwtAuthenticator(config).authenticate(bearer(token))

    assert getattr(identity, "subject", None) == "ada"


class TestReads:
    async def test_the_keys_are_read_once_while_they_are_fresh(
        self, keys: RemoteKeySet, provider: Provider, minutes_pass: MinutesPass
    ) -> None:
        await keys.pick("old")
        minutes_pass(4)

        assert (await keys.pick("old") is not None, provider.reads) == (True, 1)

    async def test_concurrent_tokens_share_one_read(
        self, keys: RemoteKeySet, provider: Provider
    ) -> None:
        picked = await asyncio.gather(*(keys.pick("old") for _ in range(5)))

        assert (None in picked, provider.reads) == (False, 1)


class TestRotation:
    async def test_a_new_key_is_read_when_a_token_names_it(
        self, keys: RemoteKeySet, provider: Provider, minutes_pass: MinutesPass
    ) -> None:
        await keys.pick("old")
        provider.publish(old=_OLD, new=_NEW)
        minutes_pass(1)

        assert await keys.pick("new") is not None

    async def test_invented_key_ids_do_not_flood_the_provider(
        self, keys: RemoteKeySet, provider: Provider
    ) -> None:
        await keys.pick("old")

        picked = [await keys.pick(f"invented-{number}") for number in range(5)]

        assert (picked, provider.reads) == ([None] * 5, 1)

    async def test_a_withdrawn_key_stops_verifying_at_the_next_refresh(
        self, keys: RemoteKeySet, provider: Provider, minutes_pass: MinutesPass
    ) -> None:
        await keys.pick("old")
        provider.publish(new=_NEW)
        minutes_pass(5)

        assert await keys.pick("old") is None

    async def test_withdrawing_the_last_key_is_not_an_outage(
        self,
        keys: RemoteKeySet,
        provider: Provider,
        minutes_pass: MinutesPass,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        await keys.pick("old")
        provider.publish()
        minutes_pass(5)

        assert await keys.pick("old") is None
        assert HttpEvent.KEY_SET_UNUSABLE in caplog.messages

    async def test_a_clock_set_back_does_not_keep_a_withdrawn_key(
        self, keys: RemoteKeySet, provider: Provider, minutes_pass: MinutesPass
    ) -> None:
        await keys.pick("old")
        provider.publish(new=_NEW)
        minutes_pass(-120)

        assert await keys.pick("old") is None


class TestOutage:
    async def test_the_keys_in_memory_verify_until_they_expire(
        self, keys: RemoteKeySet, provider: Provider, minutes_pass: MinutesPass
    ) -> None:
        await keys.pick("old")
        provider.is_down = True
        minutes_pass(59)
        assert await keys.pick("old") is not None

        minutes_pass(60)
        with pytest.raises(AuthenticationUnavailable):
            await keys.pick("old")

    async def test_a_known_key_does_not_wait_for_a_provider_that_just_failed(
        self, keys: RemoteKeySet, provider: Provider, minutes_pass: MinutesPass
    ) -> None:
        await keys.pick("old")
        provider.is_down = True
        minutes_pass(5)
        await keys.pick("old")
        minutes_pass(6)

        assert (await keys.pick("old") is not None, provider.reads) == (True, 2)

    async def test_an_unknown_key_cannot_be_judged(
        self, keys: RemoteKeySet, provider: Provider, minutes_pass: MinutesPass
    ) -> None:
        await keys.pick("old")
        provider.is_down = True
        minutes_pass(1)

        with pytest.raises(AuthenticationUnavailable):
            await keys.pick("new")

    async def test_a_clock_set_back_does_not_hide_the_outage(
        self, keys: RemoteKeySet, provider: Provider, minutes_pass: MinutesPass
    ) -> None:
        await keys.pick("old")
        provider.is_down = True
        minutes_pass(-120)

        with pytest.raises(AuthenticationUnavailable):
            await keys.pick("old")

    async def test_the_provider_is_tried_again_after_the_cooldown(
        self, keys: RemoteKeySet, provider: Provider, minutes_pass: MinutesPass
    ) -> None:
        provider.is_down = True
        with pytest.raises(AuthenticationUnavailable):
            await keys.pick("old")
        provider.is_down = False
        minutes_pass(1)

        assert await keys.pick("old") is not None


class TestPublishedKeys:
    async def test_a_key_that_fits_no_algorithm_is_skipped(
        self, keys: RemoteKeySet, provider: Provider
    ) -> None:
        provider.publish(old=_OLD, ed=KeyMaterial.ed25519(), short=KeyMaterial.rsa(1024))
        provider.keys += [
            {"kty": "oct", "kid": "shared", "k": "c2VjcmV0"},
            {**_NEW.public_jwk, "kid": "encryption", "use": "enc", "alg": "RSA-OAEP"},
        ]

        picked = {str(jwk["kid"]): await keys.pick(jwk["kid"]) for jwk in provider.keys}

        assert [kid for kid, key in picked.items() if key is not None] == ["old"]

    @pytest.mark.parametrize(
        "restriction",
        [{"alg": "PS256"}, {"use": "enc"}, {"key_ops": ["encrypt"]}],
        ids=["algorithm", "use", "operations"],
    )
    async def test_a_key_published_for_something_else_is_skipped(
        self, restriction: dict[str, Any], keys: RemoteKeySet, provider: Provider
    ) -> None:
        provider.keys = [{**_OLD.public_jwk, "kid": "old", **restriction}]

        assert await keys.pick("old") is None

    @pytest.mark.parametrize(
        "malformed",
        [
            "text",
            {"kty": "RSA"},
            {**_OLD.public_jwk, "key_ops": None},
            {**_OLD.public_jwk, "kid": []},
        ],
        ids=["not-an-object", "incomplete", "operations", "key-id"],
    )
    async def test_a_malformed_entry_does_not_hide_the_others(
        self, malformed: Any, keys: RemoteKeySet, provider: Provider
    ) -> None:
        provider.publish(new=_NEW)
        provider.keys.insert(0, malformed)

        assert await keys.pick("new") is not None

    async def test_two_keys_without_a_key_id_are_not_a_single_key(
        self, keys: RemoteKeySet, provider: Provider
    ) -> None:
        provider.keys = [_OLD.public_jwk, _NEW.public_jwk]

        assert await keys.pick(None) is None

    async def test_a_key_verifies_only_the_algorithm_it_is_published_for(
        self, provider: Provider
    ) -> None:
        provider.keys = [{**_OLD.public_jwk, "kid": "old", "alg": "RS256"}]
        keys = RemoteKeySet(_URL, (JwtAlgorithm.RS256, JwtAlgorithm.PS256))

        assert getattr(await keys.pick("old"), "algorithms", None) == ("RS256",)

    @pytest.mark.parametrize(
        ("published", "is_picked"), [(["old"], True), (["old", "new"], False)], ids=["one", "two"]
    )
    async def test_a_token_without_a_key_id_needs_a_single_published_key(
        self, published: list[str], is_picked: bool, keys: RemoteKeySet, provider: Provider
    ) -> None:
        provider.publish(**{kid: {"old": _OLD, "new": _NEW}[kid] for kid in published})

        assert (await keys.pick(None) is not None) is is_picked


class TestSettings:
    @pytest.mark.parametrize(
        ("settings", "match"),
        [
            ({"jwks_url": "http://idp.example.com/jwks"}, "must be an https URL"),
            ({"jwks_url": "https://"}, "must be an https URL"),
            ({"jwks_url": "https://user:key@idp.example.com"}, "without credentials"),
            ({"jwks_url": "https://idp.example.com:99999"}, "must be an https URL"),
            ({"jwks_url": "https://idp.example.com:0"}, "must be an https URL"),
            ({"algorithms": ()}, "non-empty 'algorithms'"),
            ({"algorithms": (JwtAlgorithm.HS256,)}, "'HS256' needs 'secret', not 'jwks_url'"),
            ({"public_keys": {"k1": "pem"}}, "exactly one of"),
        ],
        ids=[
            "plain-http",
            "no-host",
            "credentials",
            "port",
            "port-zero",
            "no-algorithms",
            "symmetric",
            "two-key-sources",
        ],
    )
    def test_an_unsafe_setting_is_refused(self, settings: dict[str, Any], match: str) -> None:
        with pytest.raises(ConfigError, match=match):
            JwtAuthConfig(**{"jwks_url": _URL, "algorithms": (JwtAlgorithm.RS256,), **settings})
