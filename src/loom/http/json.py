"""JSON encoding shared by every HTTP surface.

``msgspec`` raises on any type it cannot encode natively, and a response body
carries backend types the caller never declared: query rows of the SQL surface,
the answer of an agent. A bodyless 500 at the last moment is the failure this
module removes, once for all surfaces.
"""

from __future__ import annotations

import base64
from ipaddress import IPv4Address, IPv6Address
from typing import Any, Final

import msgspec


def encode_exotic(obj: Any) -> str:
    """Encode values ``msgspec`` does not handle natively.

    ``msgspec`` already covers datetime, date, UUID and Decimal; this hook adds
    IPv4/IPv6 addresses, bytes as base64, and a documented ``str()`` fallback so
    an unexpected type degrades into a readable value instead of a bodyless 500.

    Args:
        obj: Value the encoder could not serialise on its own.

    Returns:
        The textual form written to the response body.
    """
    if isinstance(obj, (IPv4Address, IPv6Address)):
        return str(obj)
    if isinstance(obj, bytes):
        return base64.b64encode(obj).decode("ascii")
    return str(obj)


ENCODER: Final = msgspec.json.Encoder(enc_hook=encode_exotic)
"""Encoder shared by every HTTP surface, built once."""
