"""A service opens the stores it declares and no other."""

from __future__ import annotations

import pickle
from dataclasses import replace
from pathlib import Path

import pytest
import yaml

from loom.composition import Project
from loom.core.config import ConfigContext, ConfigError
from loom.core.di.container import LoomContainer
from loom.core.errors import StoreNotOpened
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.core.stores.catalog import DEFAULT_STORE, StoreCatalog, StoreKey
from loom.core.stores.repository import RepositoryToken
from loom.core.use_case.invoker import ApplicationInvoker
from loom.serverless.aws.lambda_ import LambdaRuntime
from tests.helpers.composition import WithOverrides
from tests.helpers.package_writer import PackageWriter

_UNRESOLVABLE = "${oc.env:CATALOGUE_URL_NOBODY_SETS}"


@pytest.fixture
def unreachable_store(catalogue_project: Project) -> Project:
    """The catalogue application, the URL of its one store impossible to resolve."""
    document = catalogue_project.config.document()
    document["stores"]["default"]["url"] = _UNRESOLVABLE
    return replace(catalogue_project, config=ConfigContext.from_dict(document))


_ARCHIVE_SOURCE = """\
from loom.core.model import BaseModel, ColumnField
from loom.core.stores.repository import RepoFor
from loom.core.use_case import Joined, UseCase
from catalogue_app import Order


class ArchivedOrder(BaseModel):
    __tablename__ = "archived_orders"
    __store__ = "archive"
    id: str = ColumnField(primary_key=True)


class MoveToArchive(UseCase[Order, None]):
    def __init__(self, archived: Joined[RepoFor[ArchivedOrder]]) -> None:
        self._archived = archived

    async def execute(self) -> None:
        return None
"""


@pytest.fixture
def archive_project(
    catalogue_config: str, write_package: PackageWriter, installed: InstalledEntryPoints
) -> Project:
    """The catalogue application and a Mongo store whose settings are impossible to resolve."""
    write_package("archive_app", {"__init__.py": _ARCHIVE_SOURCE})
    path = Path(catalogue_config)
    document = yaml.safe_load(path.read_text(encoding="utf-8"))
    document["app"]["packages"].append("archive_app")
    document["stores"]["archive"] = {"backend": "mongo", "transactions": _UNRESOLVABLE}
    path.write_text(yaml.safe_dump(document), encoding="utf-8")
    return Project.load(catalogue_config, environment="test", installed=installed)


class TestServiceStores:
    def test_a_use_case_joining_a_store_left_closed_compiles_without_reading_its_settings(
        self, archive_project: Project
    ) -> None:
        application = archive_project.compose(LambdaRuntime(service="worker"))

        archive = application.kernel.container.resolve(StoreCatalog).specs[StoreKey("archive")]
        with pytest.raises(StoreNotOpened, match="'archive'"):
            archive.section()

    async def test_a_service_without_stores_starts_and_never_reads_their_sections(
        self, unreachable_store: Project
    ) -> None:
        application = unreachable_store.compose(LambdaRuntime(service="notify"))

        async with application.running():
            answer = await application.kernel.container.resolve(ApplicationInvoker).invoke_name(
                "catalogue-archive"
            )

        assert answer == 0

    def test_a_service_reads_the_section_of_a_store_it_declares(
        self, unreachable_store: Project
    ) -> None:
        with pytest.raises(ConfigError, match="CATALOGUE_URL_NOBODY_SETS"):
            unreachable_store.compose(LambdaRuntime(service="worker"))

    async def test_using_a_store_the_service_does_not_declare_names_the_missing_key(
        self, catalogue_project: Project
    ) -> None:
        application = catalogue_project.compose(LambdaRuntime(service="notify"))
        invoker = application.kernel.container.resolve(ApplicationInvoker)

        async with application.running():
            with pytest.raises(StoreNotOpened, match="add 'default' to the stores of the service"):
                await invoker.invoke_name("catalogue-stock", payload={"name": "Lamp"})

    def test_a_repository_the_application_binds_is_kept_for_a_store_left_closed(
        self, catalogue_project: Project
    ) -> None:
        product = next(
            model for model in catalogue_project.discovered.models if model.__name__ == "Product"
        )
        own = object()

        def bind_own(container: LoomContainer) -> None:
            container.register_instance(RepositoryToken(product), own)

        application = catalogue_project.compose(
            WithOverrides(LambdaRuntime(service="notify"), bind_own)
        )

        assert application.kernel.container.resolve(RepositoryToken(product)) is own

    def test_the_error_survives_pickling_and_is_not_retried(self) -> None:
        error = pickle.loads(pickle.dumps(StoreNotOpened(DEFAULT_STORE)))

        assert (type(error), error.key, error.is_retryable) == (
            StoreNotOpened,
            DEFAULT_STORE,
            False,
        )
