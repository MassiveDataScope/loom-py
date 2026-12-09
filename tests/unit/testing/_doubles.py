"""Models and repositories shared by the loom.testing unit tests."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any, cast

from fastapi.testclient import TestClient

from loom.composition import Application
from loom.core.command.base import Command
from loom.core.job.job import Job
from loom.core.job.service import JobService
from loom.core.model import BaseModel, ColumnField, LoomStruct
from loom.core.stores.repository import repository_for
from loom.core.use_case.markers import Input
from loom.core.use_case.use_case import UseCase
from loom.rest.model import RestInterface, RestRoute
from loom.testing import make
from loom.testing.http_harness import HttpTestHarness
from tests.helpers.jobs import JobActivity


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


class Product(BaseModel):
    __tablename__ = "harness_products"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    name: str = ColumnField(length=64)


class CreateProductCmd(Command, frozen=True):
    name: str


class GetProductUseCase(UseCase[Product, Product | None]):
    async def execute(self, product_id: int) -> Product | None:
        return await self.main_repo.get_by_id(product_id)


class CreateProductUseCase(UseCase[Product, Product]):
    async def execute(self, cmd: CreateProductCmd = Input()) -> Product:
        return cast(Product, await self.main_repo.create(cmd))


class ProductInterface(RestInterface[Product]):
    prefix = "/products"
    routes = (
        make(RestRoute, use_case=GetProductUseCase, method="GET", path="/{product_id}"),
        make(RestRoute, use_case=CreateProductUseCase, method="POST", path="/", status_code=201),
    )


class StockedJob(Job[None]):
    """Records the product it was sent for after some I/O, and sends the next until two are."""

    def __init__(self, jobs: JobService, activity: JobActivity) -> None:
        self._jobs = jobs
        self._activity = activity

    async def execute(self, product_id: int) -> None:
        await asyncio.sleep(0.01)
        self._activity.record(f"stocked {product_id}")
        if product_id == 1:
            await self._jobs.dispatch_now(StockedJob, params={"product_id": 2})


class RestockProductUseCase(UseCase[Product, bool]):
    def __init__(self, jobs: JobService) -> None:
        super().__init__()
        self._jobs = jobs

    async def execute(self, product_id: int) -> bool:
        self._jobs.dispatch_after_commit(StockedJob, params={"product_id": product_id})
        return True


class RestockInterface(RestInterface[Product]):
    prefix = "/restocks"
    routes = (make(RestRoute, use_case=RestockProductUseCase, method="POST", path="/{product_id}"),)


@dataclass(frozen=True)
class BuiltHarness:
    """A harness, the client of the app it built, and the application it composed then."""

    harness: HttpTestHarness
    client: TestClient
    composed: Application | None
