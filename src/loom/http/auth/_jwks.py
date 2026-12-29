"""The public keys an identity provider publishes, read from its JWKS URL."""

from __future__ import annotations

import asyncio
import logging
import math
import time
from collections.abc import Callable, Iterable
from typing import Any, Final

from loom.core.cache._single_flight import SingleFlight
from loom.core.config.errors import ConfigError
from loom.core.errors.summary import ErrorSummary
from loom.http.auth.errors import AuthenticationUnavailable
from loom.http.auth.keys import JwtKeyMaterial, Key, KeySet, load_pyjwt
from loom.http.event import HttpEvent

_logger = logging.getLogger(__name__)

REFRESH_SECONDS: Final = 300
"""Age at which the keys are read again: how long a withdrawn key may still verify."""

EXPIRY_SECONDS: Final = 3600
"""Age at which the keys stop verifying while the provider cannot be reached."""

COOLDOWN_SECONDS: Final = 10
"""Least time between two reads, so tokens with invented key ids cannot flood the provider."""

_TIMEOUT_SECONDS: Final = 5


class RemoteKeySet:
    """The keys published at one URL, read on the first token and kept in memory.

    They are read again when they are old or when a token names a key they do
    not hold, which is how a rotated key arrives. Concurrent requests share one
    read. The URL is the configured one, never one a token names.

    Args:
        url: The provider's JWKS URL.
        algorithms: The algorithms accepted; a key that fits none is skipped.
        clock: Seconds that only go forward; for tests.

    Raises:
        ImportError: When the optional ``pyjwt`` dependency is not installed.
    """

    def __init__(
        self,
        url: str,
        algorithms: tuple[str, ...],
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._url = url
        self._algorithms = algorithms
        self._clock = clock
        self._client = load_pyjwt().PyJWKClient(url, cache_jwk_set=False, timeout=_TIMEOUT_SECONDS)
        self._reads = SingleFlight()
        self._keys = KeySet({})
        self._tried_at = -math.inf
        self._read_at = -math.inf

    async def pick(self, key_id: str | None, /) -> Key | None:
        """The published key with this ``kid``, or ``None`` when the provider has none.

        Raises:
            AuthenticationUnavailable: When the provider cannot be read and the
                keys in memory cannot decide.
        """
        if self._age >= REFRESH_SECONDS or await self._keys.pick(key_id) is None:
            await self._reads.run(self._url, self._read)
        key = await self._keys.pick(key_id)
        is_undecided = key is None and self._read_at < self._tried_at
        if is_undecided or self._age >= EXPIRY_SECONDS:
            raise AuthenticationUnavailable(f"the key set at {self._url} cannot be read")
        return key

    @property
    def _age(self) -> float:
        return self._clock() - self._read_at

    async def _read(self) -> None:
        """Replace the keys with the published ones; a failed read keeps those in memory."""
        now = self._clock()
        if now - self._tried_at < COOLDOWN_SECONDS:
            return
        self._tried_at = now
        try:
            self._keys = self._fitting(await asyncio.to_thread(self._client.get_signing_keys))
        except Exception as exc:  # noqa: BLE001
            _logger.warning(HttpEvent.KEY_SET_UNREADABLE, extra=ErrorSummary.of(exc).fields())
            return
        self._read_at = now

    def _fitting(self, published: Iterable[Any]) -> KeySet:
        """The published keys that verify with the configured algorithms.

        Raises:
            ConfigError: When none does.
        """
        keys: dict[str, Key] = {}
        for jwk in published:
            try:
                keys[jwk.key_id] = JwtKeyMaterial.from_jwk(jwk).verifying_key(self._algorithms)
            except ConfigError as unfit:
                _logger.debug(HttpEvent.KEY_SKIPPED, extra=ErrorSummary.of(unfit).fields())
        if not keys:
            raise ConfigError(f"no key at {self._url} verifies with {list(self._algorithms)}")
        return KeySet(keys)
