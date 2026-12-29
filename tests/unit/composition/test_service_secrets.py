"""A service opens the secrets it lists and no other."""

from __future__ import annotations

from collections.abc import Callable

import pytest

from loom.celery.runtime import CeleryRuntime
from loom.composition.project import Project
from loom.core.config import ConfigContext, ConfigError
from loom.core.config.errors import SecretFieldError
from loom.core.errors import SecretNotGranted
from loom.core.model import LoomFrozenStruct
from loom.core.model.redaction import Secret
from loom.prometheus.lifecycle import PrometheusLifecycleObserver
from loom.serverless.aws.lambda_ import LambdaRuntime
from loom.testing.overrides import OverrideRuntime
from tests.helpers.composition import composition_project
from tests.unit.composition.conftest import DeployedPayments, PaymentsApp, PaymentsProject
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

    def test_a_service_under_test_overrides_reveals_no_secret_it_does_not_list(
        self, payments_project: PaymentsProject
    ) -> None:
        runtime = OverrideRuntime(LambdaRuntime(service="notify"), ())
        payments = payments_project().compose(runtime).config.section("payments", PaymentsConfig)

        with pytest.raises(SecretNotGranted, match="'payment_api_key'"):
            payments.api_key.reveal()

    def test_a_service_opening_what_was_already_open_keeps_the_observability(self) -> None:
        ctx = ConfigContext.from_dict(
            {"app": {"name": "shop", "entry": "worker"}, "services": {"worker": {}}}
        )
        project = composition_project(ctx)

        application = project.compose(ServiceServing("worker"))

        assert application.observability is project.observability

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


class TestSecretInAppSection:
    def test_a_service_pinned_in_code_refuses_a_secret_read_into_the_app_name(
        self, payments_app: PaymentsApp
    ) -> None:
        with pytest.raises(SecretFieldError, match=r"app\.name reads secret 'payment_api_key'"):
            payments_app(LambdaRuntime(service="worker"))

    def test_loading_a_project_refuses_a_secret_read_into_the_app_name(
        self, project_named_by_secret: Callable[[], Project]
    ) -> None:
        with pytest.raises(SecretFieldError, match=r"app\.name reads secret 'payment_api_key'"):
            project_named_by_secret()


class TestStartUpOpening:
    def test_composing_a_deployed_service_opens_its_secrets_at_start_up(
        self, deployed_payments: DeployedPayments
    ) -> None:
        deployed_payments.keep_key()

        deployed_payments.load().compose(ServiceServing("worker"))

        assert [service for service, _config in deployed_payments.island.built] == ["ssm"]

    def test_a_deployed_service_whose_secret_cannot_be_read_fails_at_start_up(
        self, deployed_payments: DeployedPayments
    ) -> None:
        project = deployed_payments.load()

        with pytest.raises(ConfigError, match="Failed to fetch SSM parameter"):
            project.compose(ServiceServing("worker"))

    def test_a_deployed_service_listing_no_secret_opens_none(
        self, deployed_payments: DeployedPayments
    ) -> None:
        deployed_payments.load().compose(ServiceServing("notify"))

        assert deployed_payments.island.built == []

    def test_a_runtime_that_serves_no_service_opens_no_secret_under_test_overrides(
        self, deployed_payments: DeployedPayments, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("LOOM__APP__ENTRY", "worker")

        deployed_payments.load().compose(OverrideRuntime(CeleryRuntime(), ()))

        assert deployed_payments.island.built == []

    def test_loading_and_composing_outside_a_deployed_environment_reads_no_secret(
        self, deployed_payments: DeployedPayments
    ) -> None:
        deployed_payments.keep_key()

        application = deployed_payments.load("test").compose(ServiceServing("worker"))
        application.config.section("payments", PaymentsConfig)

        assert deployed_payments.island.built == []


class TestServedProject:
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
