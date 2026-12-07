from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from decimal import Decimal
from enum import Enum
from typing import TYPE_CHECKING

import msgspec

if TYPE_CHECKING:
    from loom.core.stores.repository.record import RecordWrite, WriteSchema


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
            if value is None or value is msgspec.UNSET:
                continue
            if info.is_json:
                value = msgspec.to_builtins(value, enc_hook=str)
            tags.add(f"{entity}:{name}:{cls._tag_text(value)}")
        return tags

    @classmethod
    def identity_tag(cls, entity: str, obj_id: object) -> str:
        """Return the identity dependency tag shared by reads and mutations."""
        return f"{entity}:id:{cls._tag_text(obj_id)}"

    @classmethod
    def _tag_text(cls, value: object, scalar: Callable[[object], str] = str) -> str:
        """Render scalar and compound tags without Python's integer digit limit."""
        if isinstance(value, Enum):
            return cls._tag_text(value.value, scalar)
        if isinstance(value, int) and not isinstance(value, bool):
            return str(Decimal(value))
        if isinstance(value, Mapping):
            items = ", ".join(
                f"{cls._tag_text(key, repr)}: {cls._tag_text(item, repr)}"
                for key, item in value.items()
            )
            return "{" + items + "}"
        if isinstance(value, tuple):
            items = ", ".join(cls._tag_text(item, repr) for item in value)
            return f"({items},)" if len(value) == 1 else f"({items})"
        if isinstance(value, list):
            return "[" + ", ".join(cls._tag_text(item, repr) for item in value) + "]"
        return scalar(value)
