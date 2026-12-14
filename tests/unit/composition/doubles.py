"""Doubles shared by the composition unit tests."""

from __future__ import annotations

from dataclasses import replace
from typing import Any

from loom.composition import Application, Project, Recipe
from loom.composition.phases import build_stores
from loom.core.config import ConfigContext
from loom.core.discovery.base import AppComponents
from loom.core.job.job import Job
from loom.core.model import BaseModel, ColumnField
from loom.core.stores.profile import WORKER_PROFILE
from loom.core.use_case.use_case import UseCase
from loom.testing import make
from tests.helpers.composition import Serving


class SendReceiptUseCase(UseCase[object, object]):
    """Declares no marker at all — must never be inspected for one."""

    async def execute(self) -> object:
        return None


class AcmePingJob(Job[int]):
    def execute(self) -> int:
        return 1


class AcmeProbeAdapter:
    """Compose a minimal application for SQL startup probe tests."""

    def recipe(self, project: Project) -> Recipe:
        return Recipe(
            profile=WORKER_PROFILE, discovered=make(AppComponents, models=(), use_cases=())
        )

    def mount(self, application: Application) -> Application:
        return application


class CursorNote(BaseModel):
    __tablename__ = "cursor_codec_notes"

    id: int = ColumnField(primary_key=True, autoincrement=True)


class CursorStore:
    """Build the cursor test store with the recording plugins in the supplied project."""

    def __init__(self, project: Project) -> None:
        self.project = project
        self.recipe = Serving(CursorNote).recipe(project)

    def build(self, raw: dict[str, Any], *, connection_only: bool = False) -> None:
        project = replace(self.project, config=ConfigContext.from_dict(raw))
        build_stores(project, replace(self.recipe, connection_only=connection_only))
