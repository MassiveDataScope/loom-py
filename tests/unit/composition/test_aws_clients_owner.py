"""``AwsClients`` has one owner: the recipe, which the testing harness may set."""

from __future__ import annotations

from typing import Any

import pytest

from loom.celery.runtime import CeleryRuntime
from loom.composition import Project, Recipe, phases
from loom.composition.errors import CompositionErrorCode, ReservedBindingError
from loom.connections.aws import AwsClients
from loom.core.discovery.base import AppComponents
from loom.core.model import BaseModel, ColumnField
from loom.core.resources import ResourceKind
from loom.core.stores import SERVER_PROFILE
from loom.testing import HttpTestHarness, Override
from loom.testing.overrides import OverrideRuntime
from tests.helpers import acme_aws_installer
from tests.helpers.composition import scanning


class AcmeOwnerNote(BaseModel):
    __tablename__ = "owner_notes"

    id: str = ColumnField(primary_key=True)


class RecordingAwsClients(AwsClients):
    """Hands out one placeholder client per service and records every request."""

    def __init__(self) -> None:
        super().__init__()
        self.requested: list[str] = []
        self.closed = 0

    def client(self, service: str, config: Any) -> Any:
        self.requested.append(service)
        return object()

    def close(self) -> None:
        self.closed += 1


class TestOneAwsClientsOwner:
    def test_the_supplied_clients_serve_the_transport_and_the_container(
        self, worker_project: Project
    ) -> None:
        aws = RecordingAwsClients()
        runtime = OverrideRuntime(CeleryRuntime(), (), aws=aws)

        application = worker_project.compose(runtime)

        assert application.kernel.container.resolve(AwsClients) is aws
        assert "sqs" in aws.requested

    async def test_the_supplied_clients_are_the_ones_closed_with_the_application(
        self, worker_project: Project
    ) -> None:
        aws = RecordingAwsClients()
        runtime = OverrideRuntime(CeleryRuntime(), (), aws=aws)
        application = worker_project.compose(runtime)

        async with application.running(check=False):
            pass

        assert aws.closed == 1
        assert [r.kind for r in application.resources if r.kind is ResourceKind.AWS]

    def test_the_http_harness_composes_over_the_supplied_clients(self) -> None:
        aws = RecordingAwsClients()
        harness = HttpTestHarness(aws=aws)

        harness.build_app(interfaces=[])

        assert harness.application is not None
        assert harness.application.kernel.container.resolve(AwsClients) is aws

    def test_the_stores_take_their_clients_from_the_recipe(self, worker_project: Project) -> None:
        aws = RecordingAwsClients()
        recipe = Recipe(
            profile=SERVER_PROFILE,
            discovered=AppComponents(models=(AcmeOwnerNote,), use_cases=()),
            aws=aws,
        )

        phases.Stores.build(worker_project, recipe)

        assert aws.requested == ["dynamodb"]

    def test_without_supplied_clients_the_container_holds_the_composition_own(self) -> None:
        harness = HttpTestHarness()

        harness.build_app(interfaces=[])

        assert harness.application is not None
        assert type(harness.application.kernel.container.resolve(AwsClients)) is AwsClients


class TestAwsClientsIsReserved:
    def test_an_override_binding_it_is_refused_naming_the_harness_parameter(
        self, worker_project: Project
    ) -> None:
        runtime = OverrideRuntime(
            CeleryRuntime(), (Override.instance(AwsClients, RecordingAwsClients()),)
        )

        with pytest.raises(ReservedBindingError, match="aws parameter") as caught:
            worker_project.compose(runtime)

        assert caught.value.issue.code is CompositionErrorCode.RESERVED_AWS_CLIENTS
        assert caught.value.key is AwsClients

    def test_an_installer_binding_it_is_refused(self, worker_project: Project) -> None:
        project = scanning(worker_project, acme_aws_installer.MODULE)

        with pytest.raises(ReservedBindingError, match="AcmeAwsInstaller") as caught:
            project.compose(CeleryRuntime())

        assert caught.value.issue.code is CompositionErrorCode.RESERVED_AWS_CLIENTS


class TestAwsClientsCannotBeSwappedAfterComposition:
    def test_overriding_it_in_a_composed_harness_is_refused_naming_the_parameter(self) -> None:
        harness = HttpTestHarness(aws=RecordingAwsClients())
        harness.build_app(interfaces=[])

        override = Override.instance(AwsClients, RecordingAwsClients())
        with (
            pytest.raises(ReservedBindingError, match="aws parameter") as caught,
            harness.overriding(override),
        ):
            pass

        assert caught.value.issue.code is CompositionErrorCode.RESERVED_AWS_CLIENTS
