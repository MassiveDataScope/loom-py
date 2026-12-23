"""Factories for model declaration tests."""

from typing import Any, Protocol

import pytest

from loom.core.model import BaseModel, LoomStructMeta


class ModelFactory(Protocol):
    def __call__(self, **attributes: Any) -> type[BaseModel]: ...


@pytest.fixture
def model_factory() -> ModelFactory:
    def declare(**attributes: Any) -> type[BaseModel]:
        return LoomStructMeta(
            "AcmeDraft", (BaseModel,), {"__tablename__": "acme_drafts", **attributes}
        )

    return declare


class RecordingOpener:
    """Opens secrets from *values* by name, recording each name it is asked for."""

    def __init__(self, values: dict[str, Any]) -> None:
        self._values = values
        self.opened: list[str] = []

    def open(self, name: str, kind: Any = Any) -> Any:
        self.opened.append(name)
        return self._values[name]


@pytest.fixture
def opener() -> RecordingOpener:
    """An opener holding ``api_key`` and a ``db_url`` with a password."""
    return RecordingOpener({"api_key": "key-1", "db_url": "postgresql://app:pw@db:5432/app"})
