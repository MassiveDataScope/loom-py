"""Doubles shared by the composition unit tests."""

from __future__ import annotations

from loom.composition import Application, Project, Recipe
from loom.core.discovery.base import AppComponents
from loom.core.job.job import Job
from loom.core.stores.profile import WORKER_PROFILE
from loom.core.use_case.use_case import UseCase
from loom.testing import make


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
