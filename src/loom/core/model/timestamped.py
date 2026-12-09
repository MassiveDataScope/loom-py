"""Opt-in timestamped base model.

Provides :class:`TimestampedModel` for domain models that require audit
timestamps.  The store supplies timestamps when it executes the write.

Usage::

    from loom.core.model import TimestampedModel, ColumnField, DateTime

    class Order(TimestampedModel):
        __tablename__ = "orders"
        id: int = ColumnField(primary_key=True, autoincrement=True)
        total: float
"""

from __future__ import annotations

from datetime import datetime

from loom.core.model.base import BaseModel
from loom.core.model.field import CreatedAtField, UpdatedAtField


class TimestampedModel(BaseModel):
    """Opt-in base for domain models that need audit timestamps.

    Adds ``created_at`` and ``updated_at``, declared with
    :func:`~loom.core.model.field.CreatedAtField` and
    :func:`~loom.core.model.field.UpdatedAtField`, as nullable server-default
    columns; a model that needs only one declares that field itself. Both
    fields default to ``UNSET`` and are omitted from serialisation before insertion.

    **Design note:** ``trace_id`` is intentionally absent. Trace
    identifiers are an observability concern belonging to the transport
    layer, not to the domain model.

    Attributes:
        created_at: UTC timestamp set by the database at INSERT time.
            ``UNSET`` before insertion.
        updated_at: UTC timestamp updated by the database on every UPDATE.
            ``UNSET`` before insertion.
    """

    created_at: datetime | None = CreatedAtField()
    updated_at: datetime | None = UpdatedAtField()
