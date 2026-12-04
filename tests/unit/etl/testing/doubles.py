"""Test doubles for the Spark testing helpers."""

from __future__ import annotations

from dataclasses import dataclass
from types import SimpleNamespace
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


def plain_schema(columns: list[str]) -> SimpleNamespace:
    """A Spark schema of *columns*, each a ``long``."""
    return SimpleNamespace(
        fields=[
            SimpleNamespace(name=name, dataType=SimpleNamespace(typeName=lambda: "long"))
            for name in columns
        ]
    )


@dataclass(frozen=True)
class FlatRow:
    """A collected Spark row of flat values."""

    values: dict[str, Any]

    def asDict(self, recursive: bool = False) -> dict[str, Any]:  # noqa: ARG002
        return dict(self.values)


class StubSparkSession:
    """A Spark session that only builds collected frames."""

    def createDataFrame(self, data: list[tuple[Any, ...]], columns: list[str]) -> CollectedFrame:
        return CollectedFrame(
            plain_schema(columns), [FlatRow(dict(zip(columns, row, strict=True))) for row in data]
        )
