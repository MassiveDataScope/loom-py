"""Models and repositories shared by the loom.testing unit tests."""

from __future__ import annotations

from loom.core.model import BaseModel, ColumnField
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
