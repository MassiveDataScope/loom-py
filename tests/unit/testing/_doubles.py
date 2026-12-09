"""Models and repositories shared by the loom.testing unit tests."""

from __future__ import annotations

import asyncio
from typing import Any

from loom.core.model import BaseModel, ColumnField, LoomStruct
from loom.core.stores.repository import repository_for


class AcmeHarnessNote(BaseModel):
    __tablename__ = "harness_notes"

    id: int = ColumnField(primary_key=True)


@repository_for(AcmeHarnessNote)
class InMemoryNoteRepository:
    """A registered repository outside the SQLAlchemy family, built with no arguments."""


class AcmeBuiltHarnessNote(AcmeHarnessNote):
    """A model whose registered repository requires a builder."""


@repository_for(
    AcmeBuiltHarnessNote, builder=lambda context: context.repository_type(context.model)
)
class BuiltNoteRepository:
    """A repository whose model is supplied by its registered builder."""

    def __init__(self, model: type[BaseModel]) -> None:
        self.model = model


class AcmeUserRecord(LoomStruct):
    """A user known by email only, the model an ``Exists`` check names."""

    email: str


class TakenEmailRepository:
    """A duck-typed repository of :class:`AcmeUserRecord` holding one taken email.

    Args:
        taken: The only email that exists.
    """

    model = AcmeUserRecord

    def __init__(self, taken: str) -> None:
        self._taken = taken

    async def exists_by(self, field: str, value: Any) -> bool:
        """Whether *value* is the taken email."""
        await asyncio.sleep(0)
        return (field, value) == ("email", self._taken)
