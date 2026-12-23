"""Identifiers that sort by the time they were made."""

from __future__ import annotations

import secrets
import time
from uuid import UUID

_VERSION = 0x7
_VARIANT = 0b10


def uuid7() -> UUID:
    """Build a version 7 UUID (RFC 9562): the Unix time in milliseconds, then random bits.

    Its text sorts by creation time. Two ids of the same millisecond sort at
    random. It stands in for ``uuid.uuid7``, which Python has from 3.14.
    """
    milliseconds = time.time_ns() // 1_000_000
    return UUID(
        int=milliseconds << 80
        | _VERSION << 76
        | secrets.randbits(12) << 64
        | _VARIANT << 62
        | secrets.randbits(62)
    )


__all__ = ["uuid7"]
