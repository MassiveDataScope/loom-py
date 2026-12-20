"""A service opens the stores it declares and no other."""

from __future__ import annotations

import pickle
from dataclasses import replace

import pytest

from loom.composition import Project
from loom.core.config import ConfigContext
from loom.core.errors import StoreNotOpened
from loom.core.stores.catalog import DEFAULT_STORE
from loom.core.use_case.invoker import ApplicationInvoker
from loom.serverless.aws.lambda_ import LambdaRuntime

_UNRESOLVABLE = "${oc.env:CATALOGUE_URL_NOBODY_SETS}"


@pytest.fixture
def unreachable_store(catalogue_project: Project) -> Project:
    """The catalogue application, the URL of its one store impossible to resolve."""
    document = catalogue_project.config.document()
    document["stores"]["default"]["url"] = _UNRESOLVABLE
    return replace(catalogue_project, config=ConfigContext.from_dict(document))


class TestServiceStores:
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
        with pytest.raises(Exception, match="CATALOGUE_URL_NOBODY_SETS"):
            unreachable_store.compose(LambdaRuntime(service="worker"))

    async def test_using_a_store_the_service_does_not_declare_names_the_missing_key(
        self, catalogue_project: Project
    ) -> None:
        application = catalogue_project.compose(LambdaRuntime(service="notify"))
        invoker = application.kernel.container.resolve(ApplicationInvoker)

        async with application.running():
            with pytest.raises(StoreNotOpened, match="add 'default' to the stores of the service"):
                await invoker.invoke_name("catalogue-stock", payload={"name": "Lamp"})

    def test_the_error_survives_pickling_and_is_not_retried(self) -> None:
        error = pickle.loads(pickle.dumps(StoreNotOpened(DEFAULT_STORE)))

        assert (type(error), error.key, error.is_retryable) == (
            StoreNotOpened,
            DEFAULT_STORE,
            False,
        )
