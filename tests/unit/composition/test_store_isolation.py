"""Two applications in one process, each with its own store and models, do not step on each other.

ADR 0008: each store has its own metadata, compiled models, startup checks
and readiness. Composing a second application must neither drop the models
the first one compiled nor make the first one create the second one's tables.
"""

from __future__ import annotations

import sqlite3
from contextlib import closing
from pathlib import Path

import pytest

from loom.composition import AppConfig, Application, Project, Recipe
from loom.core.command import Command
from loom.core.config import ConfigContext, ConfigError
from loom.core.discovery.base import AppComponents
from loom.core.errors import ForeignSessionError
from loom.core.model import BaseModel, ColumnField
from loom.core.resources import ResourceKind
from loom.core.stores.profile import SERVER_PROFILE
from loom.core.stores.repository import PageParams
from loom.testing import make
from tests.helpers.composition import composition_project, uow_factory


class AcmeIsolatedInvoice(BaseModel):
    __tablename__ = "isolation_invoices"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    number: str = ColumnField(length=20)


class _Shipment(BaseModel):
    __tablename__ = "isolation_shipments"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    carrier: str = ColumnField(length=20)


class AcmeIsolatedAuditEntry(BaseModel):
    __tablename__ = "isolation_audit_entries"
    __store__ = "audit"

    id: int = ColumnField(primary_key=True, autoincrement=True)


class _NewInvoice(Command, frozen=True):
    number: str


class _Models:
    """Composes exactly the models it is given."""

    def __init__(self, *models: type[BaseModel]) -> None:
        self.models = models

    def recipe(self, project: Project) -> Recipe:
        del project
        return Recipe(
            profile=SERVER_PROFILE,
            discovered=AppComponents(models=self.models, use_cases=()),
            default_store_plugin="sqlalchemy",
        )

    def mount(self, application: Application) -> Application:
        return application


def _compose(database: Path, *models: type[BaseModel]) -> Application:
    ctx = ConfigContext.from_dict(
        {
            "stores": {
                "default": {"backend": "sqlalchemy", "url": f"sqlite+aiosqlite:///{database}"},
                "settings": {"cursors": {"signing": "ephemeral"}},
            },
        }
    )
    project = composition_project(ctx, app=AppConfig(name=database.stem))
    return project.compose(_Models(*models))


class TestStoreIsolation:
    @staticmethod
    def _tables(database: Path) -> set[str]:
        with closing(sqlite3.connect(database)) as connection:
            rows = connection.execute("SELECT name FROM sqlite_master WHERE type = 'table'")
            return {name for (name,) in rows}

    async def test_a_second_application_neither_drops_nor_adds_to_the_first_ones_models(
        self,
        tmp_path: Path,
    ) -> None:
        invoices, shipments = tmp_path / "invoices.db", tmp_path / "shipments.db"
        first = _compose(invoices, AcmeIsolatedInvoice)
        second = _compose(shipments, _Shipment)

        async with first.running(), second.running():
            repository = first.kernel.container.resolve_repo(AcmeIsolatedInvoice)
            created = await repository.create(_NewInvoice(number="F-1"))
            found = await repository.get_by_id(created.id)

        assert found is not None
        assert found.number == "F-1"
        assert self._tables(invoices) == {"isolation_invoices"}
        assert self._tables(shipments) == {"isolation_shipments"}

    async def test_one_model_composed_twice_serves_each_application_from_its_own_store(
        self,
        tmp_path: Path,
    ) -> None:
        left, right = tmp_path / "left.db", tmp_path / "right.db"
        first = _compose(left, AcmeIsolatedInvoice)
        second = _compose(right, AcmeIsolatedInvoice)

        async with first.running(), second.running():
            await first.kernel.container.resolve_repo(AcmeIsolatedInvoice).create(
                _NewInvoice(number="L-1")
            )
            page = await second.kernel.container.resolve_repo(AcmeIsolatedInvoice).list_paginated(
                make(PageParams)
            )

        assert page.items == ()
        assert self._tables(left) == self._tables(right) == {"isolation_invoices"}

    async def test_a_repository_never_writes_through_another_applications_unit_of_work(
        self,
        tmp_path: Path,
    ) -> None:
        """Fail closed: B's repository inside A's unit of work would use A's engine and settings."""
        invoices, shipments = tmp_path / "a.db", tmp_path / "b.db"
        first = _compose(invoices, AcmeIsolatedInvoice)
        second = _compose(shipments, AcmeIsolatedInvoice)

        async with first.running(), second.running():
            foreign = second.kernel.container.resolve_repo(AcmeIsolatedInvoice)
            factory = uow_factory(first)
            assert factory is not None
            invoice = _NewInvoice(number="B-1")
            async with factory.create():
                with pytest.raises(
                    ForeignSessionError, match=r"b\.db.*cannot join the active session.*a\.db"
                ):
                    await foreign.create(invoice)

        with closing(sqlite3.connect(invoices)) as a, closing(sqlite3.connect(shipments)) as b:
            counts = [
                db.execute("SELECT COUNT(*) FROM isolation_invoices").fetchone() for db in (a, b)
            ]
        assert counts == [(0,), (0,)]

    async def test_the_store_resource_is_named_by_its_key_and_probed_under_its_backend(
        self,
        tmp_path: Path,
    ) -> None:
        application = _compose(tmp_path / "ready.db", AcmeIsolatedInvoice)

        stores = [r.name for r in application.resources if r.kind is ResourceKind.STORE]
        async with application.running():
            ready = {key: await probe() for key, probe in application.readiness_probes().items()}

        assert stores == ["default"]
        assert ready == {"sqlalchemy": True}

    def test_a_model_of_a_store_the_configuration_does_not_declare_is_refused(
        self,
        tmp_path: Path,
    ) -> None:
        with pytest.raises(ConfigError, match=r"model AcmeIsolatedAuditEntry needs stores\.audit"):
            _compose(tmp_path / "refused.db", AcmeIsolatedInvoice, AcmeIsolatedAuditEntry)
