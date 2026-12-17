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
