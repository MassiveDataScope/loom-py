"""Storage form of model values in MongoDB documents.

BSON encodes ``datetime`` natively, at millisecond precision and without an
offset: a naive value is taken as UTC and a client built with ``tz_aware``
reads every datetime back as aware UTC. Other model types use msgspec's
builtins, including ISO strings for ``date`` and ``time``. The BSON codec
handles native values that msgspec does not recognize.

:func:`to_storage_value` applies that conversion to a document field and to a
filter value alike, so a filter compares against exactly what the document
holds. Ordinary model values need no driver import.
"""

from __future__ import annotations

from datetime import UTC, datetime

import msgspec

from loom.core.errors import InvalidValue

_MICROSECONDS_PER_MILLISECOND = 1000


class _BsonValue:
    """Carry a foreign value through msgspec for conversion by the BSON codec."""

    __slots__ = ("value",)

    def __init__(self, value: object) -> None:
        self.value = value

    def to_storage(self) -> object:
        """Return the native value as read from BSON."""
        from bson import BSON
        from bson.codec_options import CodecOptions
        from bson.errors import InvalidDocument

        try:
            return BSON.encode({"value": self.value}).decode(CodecOptions(tz_aware=True))["value"]
        except InvalidDocument as exc:
            raise InvalidValue(f"Cannot encode {type(self.value).__name__} for MongoDB") from exc


def _storage_contents(value: object) -> object:
    """Normalize native leaves recursively in a field expanded by msgspec."""
    if isinstance(value, datetime):
        utc = value.replace(tzinfo=UTC) if value.utcoffset() is None else value.astimezone(UTC)
        truncated = utc.microsecond - utc.microsecond % _MICROSECONDS_PER_MILLISECOND
        return utc.replace(microsecond=truncated)
    if isinstance(value, _BsonValue):
        return value.to_storage()
    if isinstance(value, dict):
        return {key: _storage_contents(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_storage_contents(item) for item in value]
    return value


def to_storage_value(value: object) -> object:
    """Return the form ``value`` takes inside a document.

    Args:
        value: A model field value or a filter value.

    Returns:
        The document's BSON value. ISO time strings use msgspec's spelling,
        including the ``Z`` suffix on already-stored UTC times.
    """
    return _storage_contents(
        msgspec.to_builtins(value, builtin_types=(datetime, _BsonValue), enc_hook=_BsonValue)
    )


__all__ = ["to_storage_value"]
