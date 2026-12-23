"""Storage form of model values shared by MongoDB documents and filters."""

from __future__ import annotations

import re
from datetime import datetime
from functools import cached_property
from typing import TYPE_CHECKING, Any

import msgspec

from loom.core.errors import InvalidValue

if TYPE_CHECKING:
    from bson.codec_options import CodecOptions


class _UnmappedValue(TypeError):
    """Report a leaf that msgspec cannot expand on its own."""

    def __init__(self, value: object) -> None:
        self.value_type = type(value)


class MongoValues:
    """Translate documents and filters into the values decoded from BSON."""

    @cached_property
    def _codec_options(self) -> CodecOptions[dict[str, Any]]:
        from bson.codec_options import CodecOptions

        return CodecOptions(tz_aware=True)

    @cached_property
    def _builtin_types(self) -> tuple[type, ...]:
        from bson import (
            Binary,
            Code,
            DBRef,
            Decimal128,
            Int64,
            MaxKey,
            MinKey,
            ObjectId,
            Regex,
            Timestamp,
        )
        from bson.datetime_ms import DatetimeMS

        return (
            bytes,
            datetime,
            DatetimeMS,
            ObjectId,
            Decimal128,
            Binary,
            Int64,
            Regex,
            Timestamp,
            MinKey,
            MaxKey,
            Code,
            DBRef,
            re.Pattern,
        )

    def for_write(self, document: dict[str, Any]) -> dict[str, Any]:
        """Return the document in the form a subsequent read will decode."""
        builtin_types = self._builtin_types
        while True:
            try:
                return self._round_trip(document, builtin_types)
            except _UnmappedValue as exc:
                builtin_types += (exc.value_type,)

    def for_filter(self, value: object) -> object:
        """Use BSON equality values or raise the Mongo query-validation error."""
        from bson.errors import BSONError

        try:
            return self._round_trip({"value": value}, self._builtin_types)["value"]
        except _UnmappedValue as exc:
            raise InvalidValue(f"Cannot encode {exc.value_type.__name__} for MongoDB") from exc
        except (BSONError, OverflowError) as exc:
            raise InvalidValue(f"Cannot encode {type(value).__name__} for MongoDB") from exc

    def _round_trip(
        self, document: dict[str, Any], builtin_types: tuple[type, ...]
    ) -> dict[str, Any]:
        from bson import decode, encode

        expanded = msgspec.to_builtins(
            document, builtin_types=builtin_types, enc_hook=self._unmapped
        )
        return decode(encode(expanded), codec_options=self._codec_options)

    @staticmethod
    def _unmapped(value: object) -> object:
        raise _UnmappedValue(value)


MONGO_VALUES = MongoValues()
