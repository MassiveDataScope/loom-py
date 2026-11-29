"""Test doubles for the Spark testing helpers."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class CollectedFrame:
    """A Spark frame already collected: its schema and its rows."""

    schema: Any
    rows: list[Any]

    @property
    def columns(self) -> list[str]:
        return [field.name for field in self.schema.fields]

    def collect(self) -> list[Any]:
        return self.rows
