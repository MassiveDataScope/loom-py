"""A service opens the secrets it lists and no other."""

from __future__ import annotations

from collections.abc import Callable

import pytest

from loom.composition.project import Project
from loom.core.config import ConfigError
from loom.core.config.application import AppConfig
from loom.core.errors import SecretNotGranted
from loom.core.model import LoomFrozenStruct
from loom.core.model.redaction import Secret
from loom.prometheus.lifecycle import PrometheusLifecycleObserver
from loom.serverless.aws.lambda_ import LambdaRuntime
from tests.unit.composition.conftest import PaymentsApp, PaymentsProject
from tests.unit.composition.doubles import ServiceServing


class PaymentsConfig(LoomFrozenStruct, frozen=True, kw_only=True):
    api_key: Secret[str]
    timeout_s: int


class TestServiceSecrets:
    def test_a_service_reads_the_secrets_it_lists(self, payments_project: PaymentsProject) -> None:
        application = payments_project().compose(LambdaRuntime(service="worker"))

        payments = application.config.section("payments", PaymentsConfig)
        assert payments.api_key.reveal() == "local-key"

    def test_a_service_reads_a_section_holding_a_secret_it_does_not_list(
        self, payments_project: PaymentsProject
    ) -> None:
        application = payments_project().compose(LambdaRuntime(service="notify"))

        assert application.config.section("payments", PaymentsConfig).timeout_s == 5

    def test_a_service_reveals_no_secret_it_does_not_list(
        self, payments_project: PaymentsProject
    ) -> None:
        application = payments_project().compose(LambdaRuntime(service="notify"))
        payments = application.config.section("payments", PaymentsConfig)

        with pytest.raises(SecretNotGranted, match="'payment_api_key'"):
            payments.api_key.reveal()

    def test_without_a_service_every_secret_opens(self, payments_project: PaymentsProject) -> None:
        application = payments_project().compose(LambdaRuntime())

        payments = application.config.section("payments", PaymentsConfig)
        assert payments.api_key.reveal() == "local-key"

    def test_each_composition_opens_the_secrets_of_its_own_service(
        self, payments_project: PaymentsProject
    ) -> None:
        project = payments_project()
        project.compose(LambdaRuntime(service="notify"))

        application = project.compose(LambdaRuntime(service="worker"))

        payments = application.config.section("payments", PaymentsConfig)
        assert payments.api_key.reveal() == "local-key"

    def test_a_later_composition_leaves_the_grant_of_an_earlier_application(
        self, payments_project: PaymentsProject
    ) -> None:
        project = payments_project()
        first = project.compose(LambdaRuntime(service="notify"))

        project.compose(LambdaRuntime(service="worker"))

        payments = first.config.section("payments", PaymentsConfig)
        with pytest.raises(SecretNotGranted):
            payments.api_key.reveal()

    def test_a_service_listing_a_secret_secrets_does_not_declare_is_refused(
        self, payments_project: PaymentsProject
    ) -> None:
        project = payments_project(notify=["mail_token"])

        with pytest.raises(ConfigError, match="secrets declares no secret 'mail_token'"):
            project.compose(LambdaRuntime(service="notify"))


class TestPinnedService:
    def test_a_service_pinned_in_code_reads_the_app_section_under_its_grant(
        self, payments_app: PaymentsApp
    ) -> None:
        with pytest.raises(SecretNotGranted, match=r"app\.name holds secret 'payment_api_key'"):
            payments_app(LambdaRuntime(service="notify"))


class TestServedProject:
    def test_composing_a_service_rereads_the_app_section_under_its_grant(
        self, project_named_by_secret: Callable[[], Project]
    ) -> None:
        project = project_named_by_secret()
        assert project.app.name == "local-key"

        with pytest.raises(SecretNotGranted, match=r"app\.name holds secret 'payment_api_key'"):
            project.compose(LambdaRuntime(service="notify"))

    def test_composing_a_service_opening_the_secret_reads_the_app_section(
        self, project_named_by_secret: Callable[[], Project]
    ) -> None:
        project = project_named_by_secret()

        application = project.compose(LambdaRuntime(service="worker"))

        assert AppConfig.from_config(application.config).name == "local-key"

    def test_composing_a_service_rebuilds_observers_under_its_grant(
        self, pushgateway_project: Project
    ) -> None:
        application = pushgateway_project.compose(ServiceServing("notify"))

        (observer,) = (
            observer
            for observer in application.observability.observers
            if isinstance(observer, PrometheusLifecycleObserver)
        )
        with pytest.raises(SecretNotGranted, match="'pushgateway_url'"):
            observer.flush()
