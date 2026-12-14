"""Each store an application composes gets its own backend, repositories and unit of work."""

from __future__ import annotations

import sqlite3
from contextlib import closing
from pathlib import Path
from typing import Any, Protocol

import pytest

from loom.composition import AppConfig, Application, Project
from loom.core.bootstrap.bootstrap import BootstrapError
from loom.core.config import ConfigContext, ConfigError
from loom.core.discovery.base import AppComponents
from loom.core.errors import UndeclaredStoreWrite
from loom.core.job.job import Job
from loom.core.model import BaseModel, ColumnField
from loom.core.stores.catalog import DEFAULT_STORE, StoreKey, store_binding
from loom.core.stores.repository import (
    CursorCodec,
    RepoFor,
    RepositoryBuildContext,
    RepositoryBuilder,
    repository_for,
)
from loom.core.use_case import UseCase
from loom.core.use_case.errors import UncomposedWriteStore
from loom.http.fastapi.runtime import FastAPIRuntime
from loom.rest.model import RestInterface
from loom.stores.sqlalchemy.registry import SQLAlchemyRepositoryBuilder
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository
from loom.stores.sqlalchemy.session_manager import SessionManager
from loom.testing import make
from tests.helpers.composition import Serving, composition_project
from tests.unit.composition.conftest import PerStoreProject, RecordingStores
from tests.unit.composition.doubles import (
    LEDGER,
    AcmeLedgerStoreEntry,
    PerStoreRuntime,
    RecordEntry,
    StoreAccount,
    StoreName,
    ViaDefaultService,
    ViaLedgerService,
)

pytestmark = pytest.mark.timeout(30)


def _rows(database: Path) -> dict[str, int]:
    with closing(sqlite3.connect(database)) as connection:
        tables = [n for (n,) in connection.execute("SELECT name FROM sqlite_master")]
        return {t: connection.execute(f'SELECT COUNT(*) FROM "{t}"').fetchone()[0] for t in tables}


class _RecordingBuilder:
    def __init__(self, store: StoreKey) -> None:
        self.store = store
        self.models: set[type[Any]] = set()

    def __call__(self, context: RepositoryBuildContext, /) -> object:
        assert context.container is not None
        builder = make(
            SQLAlchemyRepositoryBuilder,
            session_manager=context.container.resolve(store_binding(SessionManager, self.store)),
            cursor_codec=context.container.resolve(CursorCodec),
        )
        self.models.add(context.model)
        return builder(context)


class AcmeLedgerStoreTransfer(BaseModel):
    __tablename__ = "per_store_transfers"
    __store__ = "ledger"

    id: int = ColumnField(primary_key=True, autoincrement=True)


class TransferLookup(Protocol):
    def lookup(self) -> str: ...


@repository_for(AcmeLedgerStoreTransfer)
class _TransferRepository(SQLAlchemyRepository[AcmeLedgerStoreTransfer, int], TransferLookup):
    def lookup(self) -> str:
        return "transfer"


class AcmeBackendNamedAudit(BaseModel):
    __tablename__ = "per_store_audit"
    __store__ = "sqlalchemy"

    id: int = ColumnField(primary_key=True, autoincrement=True)


class _Entries(RestInterface[AcmeLedgerStoreEntry]):
    prefix = "/entries"
    auto = True


_SQLITE_LEDGER = {"backend": "sqlalchemy", "url": "sqlite+aiosqlite:///:memory:"}


def _rest_project(stores: dict[str, Any], monkeypatch: pytest.MonkeyPatch) -> Project:
    discovered = make(
        AppComponents, models=(AcmeLedgerStoreEntry,), use_cases=(), classes=(_Entries,)
    )
    monkeypatch.setattr(
        "loom.composition.project.PackageScanner.discover", lambda self, agents=None: discovered
    )
    ctx = ConfigContext.from_dict(
        {
            "stores": {**stores, "settings": {"cursors": {"signing": "ephemeral"}}},
        }
    )
    return composition_project(ctx, app=make(AppConfig, name="ledger"))


class _AuditRow(BaseModel):
    __tablename__ = "per_store_audit_rows"
    __store__ = "audit"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    name: str = ColumnField(length=20)


class _RecordAudit(Job[int]):
    """A job without a main model, whose primary store is ``audit``."""

    __store__ = "audit"

    def __init__(self, rows: RepoFor[_AuditRow]) -> None:
        self.rows = rows

    async def execute(self) -> int:
        created = await self.rows.create(make(StoreName, name="a"))
        return int(created.id)


class _RecordAuditUndeclared(_RecordAudit):
    __store__ = "ledger"


class _AuditUnstored(Job[int]):
    def __init__(self, rows: RepoFor[_AuditRow]) -> None:
        self.rows = rows

    async def execute(self) -> int:
        return 0


class _AuditMissing(_AuditUnstored):
    __store__ = "missing"


class _AuditBesideModel(UseCase[_AuditRow, int]):
    __store__ = "ledger"

    async def execute(self) -> int:
        return 0


def _compose_audit(tmp_path: Path, component: type[object]) -> Application:
    stores = {
        "default": {"backend": "none"},
        "audit": {"backend": "sqlalchemy", "url": f"sqlite+aiosqlite:///{tmp_path / 'audit.db'}"},
        "ledger": {"backend": "sqlalchemy", "url": f"sqlite+aiosqlite:///{tmp_path / 'ledger.db'}"},
    }
    ctx = ConfigContext.from_dict(
        {
            "stores": {**stores, "settings": {"cursors": {"signing": "ephemeral"}}},
        }
    )
    project = composition_project(ctx, app=make(AppConfig, name="audit"))
    jobs = (component,) if issubclass(component, Job) else ()
    use_cases = () if jobs else (component,)
    return project.compose(Serving(_AuditRow, AcmeLedgerStoreEntry, use_cases=use_cases, jobs=jobs))


class TestPerStoreWiring:
    async def test_a_model_of_another_store_is_written_through_that_stores_engine(
        self, application: Application, per_store_project: PerStoreProject
    ) -> None:
        async with application.running():
            await application.kernel.container.resolve_repo(AcmeLedgerStoreEntry).create(
                make(StoreName, name="e")
            )
            await application.kernel.container.resolve_repo(StoreAccount).create(
                make(StoreName, name="a")
            )

        assert [_rows(database) for database in per_store_project.databases] == [
            {"per_store_accounts": 1},
            {"per_store_entries": 1},
        ]

    def test_the_default_session_manager_is_unkeyed_and_the_others_are_keyed_by_store(
        self, application: Application, per_store_project: PerStoreProject
    ) -> None:
        container = application.kernel.container

        managers = [container.resolve(SessionManager), container.resolve((SessionManager, LEDGER))]

        assert [m.engine.url.database for m in managers] == [
            str(d) for d in per_store_project.databases
        ]

    async def test_a_use_case_whose_primary_store_is_not_the_default_commits_there(
        self, application: Application, per_store_project: PerStoreProject
    ) -> None:
        async with application.running():
            await application.kernel.invoker.invoke(RecordEntry, payload={"name": "e"})

        assert [_rows(database) for database in per_store_project.databases] == [
            {"per_store_accounts": 0},
            {"per_store_entries": 1},
        ]

    async def test_a_service_joins_the_primary_store_through_its_keyed_session_manager(
        self,
        application: Application,
    ) -> None:
        async with application.running():
            joined = await application.kernel.invoker.invoke(ViaLedgerService)

        assert joined is True

    async def test_a_service_on_the_default_session_manager_cannot_write_in_another_store(
        self,
        application: Application,
    ) -> None:
        async with application.running():
            with pytest.raises(UndeclaredStoreWrite, match="default"):
                await application.kernel.invoker.invoke(ViaDefaultService)

    @pytest.mark.parametrize(
        ("store", "served"),
        [
            pytest.param(DEFAULT_STORE, StoreAccount, id="default-store"),
            pytest.param(LEDGER, AcmeLedgerStoreEntry, id="ledger-store"),
        ],
    )
    def test_a_caller_builder_builds_the_repositories_of_its_store_only(
        self, per_store_project: PerStoreProject, store: StoreKey, served: type[BaseModel]
    ) -> None:
        builder = _RecordingBuilder(store)
        key = store_binding(RepositoryBuilder, store)

        runtime = PerStoreRuntime(lambda c: c.register_instance(key, builder))
        container = per_store_project().compose(runtime).kernel.container
        for model in (StoreAccount, AcmeLedgerStoreEntry):
            container.resolve_repo(model)

        assert builder.models == {served}

    def test_a_swapped_store_builder_builds_the_registered_family_repositories_of_its_store(
        self, per_store_project: PerStoreProject
    ) -> None:
        builder = _RecordingBuilder(LEDGER)
        key = store_binding(RepositoryBuilder, LEDGER)
        adapter = Serving(
            StoreAccount,
            AcmeLedgerStoreTransfer,
            overrides=(lambda c: c.register_instance(key, builder),),
        )

        container = per_store_project().compose(adapter).kernel.container
        capability = container.resolve(TransferLookup)

        assert (capability.lookup(), builder.models) == ("transfer", {AcmeLedgerStoreTransfer})

    async def test_two_stores_on_one_backend_keep_one_readiness_probe_each(
        self,
        application: Application,
    ) -> None:
        async with application.running():
            ready = {key: await probe() for key, probe in application.readiness_probes().items()}

        assert ready == {"sqlalchemy": True, "ledger": True}

    def test_two_served_stores_share_the_identical_cursor_codec(
        self,
        per_store_project: PerStoreProject,
        recording_stores: RecordingStores,
    ) -> None:
        project = per_store_project(installed=recording_stores.installed)

        project.compose(Serving(StoreAccount, AcmeLedgerStoreEntry))

        default, ledger = recording_stores.contexts
        assert (default.cursor_codec.signing, default.cursor_codec is ledger.cursor_codec) == (
            "ephemeral",
            True,
        )

    def test_a_store_named_after_the_default_stores_backend_is_refused_before_any_is_built(
        self,
        per_store_project: PerStoreProject,
        recording_stores: RecordingStores,
    ) -> None:
        source = per_store_project(second="sqlalchemy", installed=recording_stores.installed)

        with pytest.raises(ConfigError, match=r"stores\.sqlalchemy would report its readiness"):
            source.compose(Serving(AcmeBackendNamedAudit))

        assert recording_stores.contexts == []

    def test_autocrud_routes_of_a_model_follow_the_backend_of_its_store(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        project = _rest_project(
            {"default": {"backend": "none"}, "ledger": _SQLITE_LEDGER}, monkeypatch
        )

        application = project.compose(FastAPIRuntime())

        assert {route.path for route in _Entries.declared_routes()} >= {"/", "/{id}"}
        assert application.kernel.container.resolve_repo(AcmeLedgerStoreEntry) is not None

    def test_autocrud_routes_of_a_model_in_a_store_without_repositories_are_refused(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        stores = {"default": _SQLITE_LEDGER, "ledger": {"backend": "none"}}
        project = _rest_project(stores, monkeypatch)
        adapter = FastAPIRuntime()

        with pytest.raises(
            ConfigError,
            match="AcmeLedgerStoreEntry belongs to store 'ledger', a connection-only none store",
        ):
            project.compose(adapter)

    async def test_a_job_without_a_main_model_writes_to_the_store_it_declares(
        self, tmp_path: Path
    ) -> None:
        application = _compose_audit(tmp_path, _RecordAudit)
        kernel = application.kernel

        async with application.running():
            await kernel.executor.execute(kernel.factory.build(_RecordAudit))

        assert _rows(tmp_path / "audit.db") == {"per_store_audit_rows": 1}

    async def test_a_job_declaring_another_store_may_still_not_write_to_audit(
        self, tmp_path: Path
    ) -> None:
        application = _compose_audit(tmp_path, _RecordAuditUndeclared)
        kernel = application.kernel

        async with application.running():
            job = kernel.factory.build(_RecordAuditUndeclared)
            with pytest.raises(UndeclaredStoreWrite, match="audit"):
                await kernel.executor.execute(job)

        assert _rows(tmp_path / "audit.db") == {"per_store_audit_rows": 0}

    @pytest.mark.parametrize(
        ("component", "error", "match"),
        [
            (_AuditUnstored, UncomposedWriteStore, "default"),
            (_AuditMissing, ConfigError, r"__store__ of _AuditMissing needs stores\.missing"),
            (_AuditBesideModel, BootstrapError, "declares __store__ but writes to the store"),
        ],
        ids=["no-store", "undeclared-store", "beside-a-main-model"],
    )
    def test_a_store_a_component_declares_is_checked_at_composition(
        self, tmp_path: Path, component: type[object], error: type[Exception], match: str
    ) -> None:
        with pytest.raises(error, match=match):
            _compose_audit(tmp_path, component)
