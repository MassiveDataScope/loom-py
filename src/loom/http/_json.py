"""JSON encoding shared by every HTTP surface.

``msgspec`` raises on any type it cannot encode natively, and a response body
carries backend types the caller never declared: query rows of the SQL surface,
the answer of an agent. A bodyless 500 at the last moment is the failure this
module removes, once for all surfaces.
"""

from __future__ import annotations

from typing import Final

import msgspec

ENCODER: Final = msgspec.json.Encoder(enc_hook=str)
"""Encoder shared by every HTTP surface, built once.

``msgspec`` encodes datetime, date, UUID, Decimal and bytes (as base64)
natively; any other value, such as an IP address, is written as its ``str()``
so an unexpected type degrades into a readable value instead of a bodyless 500.
"""
