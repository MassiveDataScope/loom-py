from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import date, time, timedelta
from decimal import Decimal
from enum import Enum
from typing import TYPE_CHECKING
from uuid import UUID

import msgspec

if TYPE_CHECKING:
    from loom.core.stores.repository.record import RecordWrite, WriteSchema

_SCALAR_TYPES = (str, bytes, bytearray, int, float, Decimal, date, time, timedelta, UUID)


@dataclass(frozen=True, slots=True)
class MutationEvent:
    """Immutable record of a single mutation within a transaction.

    Attributes:
        entity: Normalized entity name (e.g. ``"user"``).
        op: Operation type (``"create"``, ``"update"``, or ``"delete"``).
        ids: Primary keys of the affected entities.
        changed_fields: Model columns written, including store fills. Empty for
            deletes and for cache wrapper invalidations.
        tags: Cache dependency tags to invalidate upon commit.
    """

    entity: str
    op: str
    ids: tuple[object, ...]
    changed_fields: frozenset[str] = field(default_factory=frozenset)
    tags: frozenset[str] = field(default_factory=frozenset)

    @classmethod
    def written(
        cls,
        schema: WriteSchema,
        op: str,
        rows: Sequence[msgspec.Struct],
        writes: Sequence[RecordWrite],
    ) -> MutationEvent:
        """Build a mutation from stored rows and the columns decided for the write."""
        ids = tuple(schema.primary_key.id_of(row) for row in rows)
        tags = {f"{schema.entity_name}:list"}
        for row, obj_id in zip(rows, ids, strict=True):
            tags.update(cls._row_tags(schema, row, obj_id))
        return cls(
            entity=schema.entity_name,
            op=op,
            ids=ids,
            changed_fields=frozenset().union(*(write.columns for write in writes)),
            tags=frozenset(tags),
        )

    @classmethod
    def deleted(cls, schema: WriteSchema, row: object, obj_id: object) -> MutationEvent:
        """Build a deletion event from the requested identity and the removed row."""
        tags = cls._row_tags(schema, row, schema.primary_key.id_of(row))
        tags.add(f"{schema.entity_name}:list")
        return cls(entity=schema.entity_name, op="delete", ids=(obj_id,), tags=frozenset(tags))

    @classmethod
    def _row_tags(cls, schema: WriteSchema, row: object, obj_id: object) -> set[str]:
        entity = schema.entity_name
        tags = {cls.identity_tag(entity, obj_id)} if obj_id is not None else set()
        for name, info in schema.columns.items():
            value = getattr(row, name, None)
            if not info.is_scalar:
                scalar = value.value if isinstance(value, Enum) else value
                if info.kind is not None or not isinstance(scalar, _SCALAR_TYPES):
                    continue
            if value is not None and value is not msgspec.UNSET:
                tags.add(cls.column_tag(entity, name, value))
        return tags

    @classmethod
    def identity_tag(cls, entity: str, obj_id: object) -> str:
        """Return the identity dependency tag shared by reads and mutations."""
        if isinstance(obj_id, tuple):
            items = ", ".join(cls._tag_text(item, repr) for item in obj_id)
            obj_id = f"({items},)" if len(obj_id) == 1 else f"({items})"
        return cls.column_tag(entity, "id", obj_id)

    @classmethod
    def column_tag(cls, entity: str, field: str, value: object) -> str:
        """Return the dependency tag shared by scalar columns and cache lookups."""
        return f"{entity}:{field}:{cls._tag_text(value)}"

    @staticmethod
    def _tag_text(value: object, scalar: Callable[[object], str] = str) -> str:
        """Render a scalar tag without Python's integer digit limit."""
        if isinstance(value, Enum):
            value = value.value
        if isinstance(value, int) and not isinstance(value, bool):
            return str(Decimal(value))
        return scalar(value)
