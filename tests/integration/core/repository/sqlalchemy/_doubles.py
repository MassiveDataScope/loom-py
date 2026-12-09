"""Models and doubles for this test package."""

from __future__ import annotations

from datetime import date
from typing import NamedTuple

from loom.core.cache import (
    CacheConfig,
    CacheStore,
)
from loom.core.command import Command
from loom.core.model import BaseModel, ColumnField


class _Gateways(NamedTuple):
    # ``CacheGateway`` overloads ``get_value`` while ``CacheStore`` declares it
    # once, so a type checker does not see the gateway as a structural match.
    # It is one at runtime; the cast keeps the fixture honest about that.
    data: CacheStore
    counters: CacheStore
    config: CacheConfig


class DatedEvent(BaseModel):
    """Model whose primary key msgpack renders as a string."""

    __tablename__ = "dated_events"

    id: date = ColumnField(primary_key=True)
    label: str = ColumnField(length=32)


class CreateDatedEvent(Command, frozen=True):
    """Creation payload for :class:`DatedEvent`."""

    id: date
    label: str


class UpdateDatedEvent(Command, frozen=True):
    """Update payload for :class:`DatedEvent`."""

    label: str
