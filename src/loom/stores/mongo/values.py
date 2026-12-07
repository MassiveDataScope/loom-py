"""Storage form of model values shared by MongoDB documents and filters."""

from __future__ import annotations

import re
from datetime import UTC, datetime
from functools import cached_property

import msgspec

from loom.core.errors import InvalidValue

_MICROSECONDS_PER_MILLISECOND = 1000
_SCALARS = frozenset({str, int, float, bool, type(None)})


class _UnmappedValue(TypeError):
    """Report a leaf that msgspec cannot expand on its own."""

    def __init__(self, value: object) -> None:
        self.value_type = type(value)


class MongoValues:
    """Expand model values while preserving native BSON leaves and UTC precision."""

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

        return (
            datetime,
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

    def for_write(self, value: object) -> object:
        """Expand a value, leaving unknown leaf types for the driver to serialize."""
        if type(value) in _SCALARS:
            return value
        builtin_types = self._builtin_types
        while True:
            try:
                return self._expand(value, builtin_types)
            except _UnmappedValue as exc:
                builtin_types += (exc.value_type,)

    def for_filter(self, value: object) -> object:
        """Expand a filter value or raise the Mongo query-validation error."""
        if type(value) in _SCALARS:
            return value
        try:
            return self._expand(value, self._builtin_types)
        except _UnmappedValue as exc:
            raise InvalidValue(f"Cannot encode {exc.value_type.__name__} for MongoDB") from exc

    def _expand(self, value: object, builtin_types: tuple[type, ...]) -> object:
        return self._normalize(
            msgspec.to_builtins(value, builtin_types=builtin_types, enc_hook=self._unmapped)
        )

    @staticmethod
    def _unmapped(value: object) -> object:
        raise _UnmappedValue(value)

    def _normalize(self, value: object) -> object:
        if isinstance(value, datetime):
            utc = value.replace(tzinfo=UTC) if value.utcoffset() is None else value.astimezone(UTC)
            truncated = utc.microsecond - utc.microsecond % _MICROSECONDS_PER_MILLISECOND
            return utc.replace(microsecond=truncated)
        if isinstance(value, re.Pattern):
            from bson import Regex

            return Regex.from_native(value)
        if isinstance(value, dict):
            return {key: self._normalize(item) for key, item in value.items()}
        if isinstance(value, (list, tuple)):
            return [self._normalize(item) for item in value]
        return value


MONGO_VALUES = MongoValues()
