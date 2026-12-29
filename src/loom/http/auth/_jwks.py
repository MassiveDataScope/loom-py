"""The public keys an identity provider publishes, read from its JWKS URL."""

from __future__ import annotations

import asyncio
import logging
import math
import time
from collections.abc import Iterable, Mapping
from typing import Any, Final

from loom.core.errors.summary import ErrorSummary
from loom.core.single_flight import SingleFlight
from loom.http.auth.errors import AuthenticationUnavailable
from loom.http.auth.keys import Key, KeySet, load_pyjwt
from loom.http.event import HttpEvent

_logger = logging.getLogger(__name__)

REFRESH_SECONDS: Final = 300
"""Age at which the keys are read again: how long a withdrawn key may still verify.

Measured by wall clock: a frozen Lambda stops a monotonic one.
"""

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

    Raises:
        ImportError: When the optional ``pyjwt`` dependency is not installed.
    """

    def __init__(self, url: str, algorithms: tuple[str, ...]) -> None:
        self._url = url
        self._algorithms = algorithms
        self._client = load_pyjwt().PyJWKClient(
            url,
            cache_jwk_set=False,
            timeout=_TIMEOUT_SECONDS,
            headers={"User-Agent": "loom"},
        )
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
        key = await self._current(key_id)
        if key is None or _seconds_since(self._tried_at) >= REFRESH_SECONDS:
            await self._reads.run(self._url, self._read)
            key = await self._current(key_id)
        if key is None and self._read_at != self._tried_at:
            raise AuthenticationUnavailable(f"the key set at {self._url} cannot be read")
        return key

    async def _current(self, key_id: str | None) -> Key | None:
        """The key in memory with this ``kid``, unless the keys have expired."""
        if _seconds_since(self._read_at) >= EXPIRY_SECONDS:
            return None
        return await self._keys.pick(key_id)

    async def _read(self) -> None:
        """Replace the keys with the published ones; a failed read keeps those in memory."""
        if _seconds_since(self._tried_at) < COOLDOWN_SECONDS:
            return
        self._tried_at = tried_at = time.time()
        try:
            async with asyncio.timeout(_TIMEOUT_SECONDS):
                published = await asyncio.to_thread(self._client.fetch_data)
            self._keys = self._usable(published["keys"])
        except Exception:  # noqa: BLE001
            _logger.warning(HttpEvent.KEY_SET_UNREADABLE, exc_info=True)
            return
        self._read_at = tried_at

    def _usable(self, published: Iterable[Mapping[str, Any]]) -> KeySet:
        """The published keys that verify with the configured algorithms; warns when none does.

        An entry that is unfit or malformed is skipped alone. Each key without a
        ``kid`` keeps its own place, so two of them never pass for a single key.
        """
        keys: dict[str, Key] = {}
        for position, jwk in enumerate(published):
            try:
                keys[jwk.get("kid") or f"#{position}"] = Key.from_jwk(jwk, self._algorithms)
            except Exception as unfit:  # noqa: BLE001
                _logger.debug(HttpEvent.KEY_SKIPPED, extra=ErrorSummary.of(unfit).fields())
        if not keys:
            _logger.warning(HttpEvent.KEY_SET_UNUSABLE)
        return KeySet(keys)


def _seconds_since(moment: float) -> float:
    """The distance to *moment* by wall clock, so a clock set back does not stop the ageing."""
    return abs(time.time() - moment)
