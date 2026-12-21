"""Doubles shared by the composition unit tests."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from functools import partial
from importlib.metadata import EntryPoint
from typing import Self, cast

from loom.composition import Application, Project, Recipe
from loom.core.command import Command
from loom.core.config import ConfigContext
from loom.core.di.container import BindingKey, LoomContainer
from loom.core.di.scope import Scope
from loom.core.discovery.base import AppComponents
from loom.core.job.job import Job
from loom.core.model import BaseModel, ColumnField
from loom.core.stores import StorePlugin, StorePluginContext, StoreWiring
from loom.core.stores.catalog import PLUGIN_ENTRY_POINT_GROUP, StoreKey
from loom.core.stores.none import NullStorePlugin
from loom.core.stores.profile import WORKER_PROFILE
from loom.core.stores.repository import RepoFor
from loom.core.use_case import Input, UseCase
from loom.rest.model import RestInterface
from loom.stores.sqlalchemy.plugin import SQLAlchemyStorePlugin
from loom.stores.sqlalchemy.session_manager import SessionManager
from loom.stores.sqlalchemy.transactional import transactional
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


STORE_CONTEXTS: list[StorePluginContext] = []


class RecordingStorePlugin:
    """Record the context before handing it to the real backend in the MRO."""

    def build(
        self, ctx: ConfigContext, models: Sequence[type[BaseModel]], context: StorePluginContext
    ) -> StoreWiring:
        STORE_CONTEXTS.append(context)
        return cast(StorePlugin, super()).build(ctx, models, context)


class RecordingSQLAlchemyStorePlugin(RecordingStorePlugin, SQLAlchemyStorePlugin):
    pass


class RecordingNullStorePlugin(RecordingStorePlugin, NullStorePlugin):
    pass


RECORDING_STORE_ENTRIES = tuple(
    EntryPoint(plugin.name, f"{__name__}:{plugin.__name__}", PLUGIN_ENTRY_POINT_GROUP)
    for plugin in (RecordingSQLAlchemyStorePlugin, RecordingNullStorePlugin)
)


LEDGER = StoreKey("ledger")


class StoreAccount(BaseModel):
    __tablename__ = "per_store_accounts"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    name: str = ColumnField(length=20)


class AcmeLedgerStoreEntry(BaseModel):
    __tablename__ = "per_store_entries"
    __store__ = "ledger"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    name: str = ColumnField(length=20)


class StoreName(Command, frozen=True):
    name: str


class RecordEntry(UseCase[AcmeLedgerStoreEntry, int]):
    """A use case whose primary store is ``ledger``, not ``default``."""

    def __init__(self, entries: RepoFor[AcmeLedgerStoreEntry]) -> None:
        self.entries = entries

    async def execute(self, cmd: StoreName = Input()) -> int:
        created = await self.entries.create(cmd)
        return int(created.id)


class _Service:
    """A service whose ``@transactional`` method joins the store of its session manager."""

    def __init__(self, session_manager: SessionManager) -> None:
        self.session_manager = session_manager

    @classmethod
    def from_container(cls, container: LoomContainer, key: BindingKey) -> Self:
        return cls(container.resolve(key))

    @transactional
    async def joined(self) -> bool:
        return self.session_manager.active_session is not None


class _LedgerService(_Service):
    pass


class _DefaultService(_Service):
    pass


class ViaLedgerService(UseCase[AcmeLedgerStoreEntry, bool]):
    def __init__(self, service: _LedgerService) -> None:
        self.service = service

    async def execute(self) -> bool:
        return await self.service.joined()


class ViaDefaultService(UseCase[AcmeLedgerStoreEntry, bool]):
    def __init__(self, service: _DefaultService) -> None:
        self.service = service

    async def execute(self) -> bool:
        return await self.service.joined()


class PerStoreRuntime(Serving):
    def __init__(self, *modules: Callable[[LoomContainer], None]) -> None:
        super().__init__(
            StoreAccount,
            AcmeLedgerStoreEntry,
            use_cases=(RecordEntry, ViaLedgerService, ViaDefaultService),
            overrides=(self._services, *modules),
        )

    @staticmethod
    def _services(container: LoomContainer) -> None:
        container.register(
            _LedgerService,
            partial(_LedgerService.from_container, container, (SessionManager, LEDGER)),
            scope=Scope.APPLICATION,
        )
        container.register(
            _DefaultService,
            partial(_DefaultService.from_container, container, SessionManager),
            scope=Scope.APPLICATION,
        )


class LedgerEntries(RestInterface[AcmeLedgerStoreEntry]):
    prefix = "/entries"
    auto = True


class ServiceServing(Serving):
    """Compose nothing for *service*, as a runtime naming the service it serves."""

    def __init__(self, service: str) -> None:
        super().__init__(lenient=True)
        self.service = service
