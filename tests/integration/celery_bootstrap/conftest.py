from __future__ import annotations

import asyncio
from collections.abc import Iterator
from pathlib import Path

import pytest

from loom.celery.runtime import CeleryRuntime
from loom.composition import Project
from loom.core.di.container import LoomContainer
from loom.core.di.scope import Scope
from loom.core.engine.executor import UseCaseExecutor
from loom.core.job import JobService
from loom.core.stores.repository import CursorCodec
from loom.core.use_case.factory import UseCaseFactory
from loom.stores.sqlalchemy.schema import compile_all, get_metadata, reset_registry
from loom.stores.sqlalchemy.session_manager import SessionManager
from loom.testing import make
from tests.helpers import acme_recording_callbacks
from tests.helpers.acme_recording_callbacks import AcmeCallbackSink
from tests.helpers.composition import WithOverrides, scanning
from tests.helpers.jobs import InlineServiceFixture
from tests.helpers.package_writer import ScanPackage
from tests.helpers.persistence import open_session_manager_at

from ._record_jobs import _JOBS, EagerApp, _Record, _RecordRepository


@pytest.fixture
def eager_app(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, scanned_package: ScanPackage
) -> Iterator[EagerApp]:
    """Mount eager tasks and dispose of the store they use during the test."""
    db_path = tmp_path / "celery_integration.sqlite"
    db_url = f"sqlite+aiosqlite:///{db_path}"
    monkeypatch.setenv("LOOM_TEST_DATABASE_URL", db_url)

    config_path = Path(__file__).resolve().parent / "config" / "conf.celery.integration.yaml"

    async def create_schema() -> None:
        manager = open_session_manager_at(db_url)
        try:
            async with manager.engine.begin() as conn:
                await conn.run_sync(get_metadata().create_all)
        finally:
            await manager.close()

    callback_sink = AcmeCallbackSink()

    def _module(container: LoomContainer) -> None:
        container.register(
            _RecordRepository,
            lambda: _RecordRepository(
                session_manager=container.resolve(SessionManager),
                model=_Record,
                cursor_codec=CursorCodec(signing="ephemeral"),
            ),
            scope=Scope.REQUEST,
        )
        container.register_repo(_Record, _RecordRepository)
        container.register(AcmeCallbackSink, lambda: callback_sink, scope=Scope.APPLICATION)
        container.register(
            JobService,
            lambda: InlineServiceFixture(
                container.resolve(UseCaseFactory),
                container.resolve(UseCaseExecutor),
            ),
            scope=Scope.APPLICATION,
        )

    reset_registry()
    try:
        compile_all(_Record)
        asyncio.run(create_schema())
        adapter = CeleryRuntime(jobs=_JOBS)
        project = scanning(
            Project.load(str(config_path), code_path=None, caller="test"),
            scanned_package(*_JOBS),
            acme_recording_callbacks.MODULE,
        )
        application = project.compose(WithOverrides(adapter, _module))
        manager = application.kernel.container.resolve(SessionManager)
        try:
            yield make(EagerApp, app=adapter.mount(application), callback_sink=callback_sink)
        finally:
            asyncio.run(manager.close())
    finally:
        reset_registry()
