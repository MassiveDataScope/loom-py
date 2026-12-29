"""The REST deploy checks and how ``create_app`` applies the environment.

``loom.rest.E001`` refuses a deployed API that authenticates nobody;
``loom.rest.W001`` warns that the API publishes its schema. ``create_app``
resolves the environment once, loads ``base.yaml`` plus the overlay of the
environment from a config directory, runs the deploy checks in production and
staging, and hands the environment to the use cases through the container.
"""

from __future__ import annotations

import logging
from functools import partial
from pathlib import Path
from typing import Any

import pytest
import yaml
from fastapi.testclient import TestClient

from loom.core.checks import ChecksEvent, DeployCheckError
from loom.core.config import ConfigContext
from loom.core.config.errors import ConfigError
from loom.core.discovery.base import AppComponents
from loom.core.environment_variables import ENVIRONMENT_VARIABLE
from loom.core.stores.repository import CURSOR_SIGNING_CHECK
from loom.http.fastapi.app import create_app
from loom.rest.checks import AUDIENCE_CHECK, AUTHENTICATION_CHECK, ISSUER_CHECK, SCHEMA_CHECK
from tests.helpers.auth_installer import CUSTOM_AUTH, AuthInstaller
from tests.helpers.authenticators import HeaderAuthenticator
from tests.helpers.composition import NO_DOCS, SignedCursors, write_project
from tests.helpers.deploy_checks import DeployReportFactory, write_failing_check_module
from tests.helpers.lambda_services import lambda_service
from tests.helpers.loggers import CapturedLog
from tests.unit.rest.doubles import GET_USER, RestCheckIds, RestInterfaceFactory

_CUSTOM_AUTH: dict[str, Any] = {**NO_DOCS, "auth": {"custom": True}}
_PRODUCTION = "production"
_TOKEN_SCOPE: dict[str, str] = {"audience": "demo-api", "issuer": "demo-idp"}
_CHECKS_LOGGER = "loom.core.checks"
_SILENCED_AUTHENTICATION = {"checks": {"silenced": [AUTHENTICATION_CHECK]}}
_SILENCED_CURSOR_SIGNING = {"checks": {"silenced": [CURSOR_SIGNING_CHECK]}}
_METRICS_FINDINGS = ["loom.rest.W003"]
_HTTP_SERVICE = {"services": {"api": lambda_service({"source": "http"})}}


class TestRestChecks:
    def test_an_api_without_authentication_fails_e001(self, rest_check_ids: RestCheckIds) -> None:
        assert rest_check_ids({"name": "demo", "rest": NO_DOCS}) == [AUTHENTICATION_CHECK]

    def test_a_configured_jwt_section_passes_e001(self, rest_check_ids: RestCheckIds) -> None:
        jwt = {"secret": "${oc.env:UNSET_SECRET}", **_TOKEN_SCOPE}
        rest = {**NO_DOCS, "auth": {"jwt": jwt}}

        assert rest_check_ids({"name": "demo", "rest": rest}) == []

    @pytest.mark.parametrize(
        "shared_jwt", [{"secret": "${secrets:jwt}"}, None], ids=["mapping", "null"]
    )
    def test_a_jwt_given_by_a_placeholder_fails_e001_whatever_it_resolves_to(
        self, deploy_report: DeployReportFactory, tmp_path: Path, shared_jwt: dict[str, str] | None
    ) -> None:
        document = {
            "shared": {"jwt": shared_jwt},
            "app": {"name": "demo", "rest": {**NO_DOCS, "auth": {"jwt": "${shared.jwt}"}}},
        }
        path = tmp_path / "app.yaml"
        path.write_text(yaml.safe_dump(document), encoding="utf-8")

        report = deploy_report(ConfigContext.for_application(str(path)))

        assert AUTHENTICATION_CHECK in [r.id for r in report.results]

    def test_the_mapping_a_jwt_placeholder_points_at_cannot_be_nulled_by_an_override(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        document = {
            "shared": {"jwt": {"secret": "${secrets:jwt}"}},
            "app": {"name": "demo", "rest": {**NO_DOCS, "auth": {"jwt": "${shared.jwt}"}}},
        }
        path = tmp_path / "app.yaml"
        path.write_text(yaml.safe_dump(document), encoding="utf-8")
        monkeypatch.setenv("LOOM__SHARED__JWT", "")

        with pytest.raises(ConfigError, match="LOOM__SHARED__JWT"):
            ConfigContext.for_application(str(path))

    def test_authentication_declared_as_custom_passes_e001(
        self, rest_check_ids: RestCheckIds
    ) -> None:
        assert rest_check_ids({"name": "demo", "rest": _CUSTOM_AUTH}) == []

    def test_custom_set_to_false_still_fails_e001(self, rest_check_ids: RestCheckIds) -> None:
        rest = {**NO_DOCS, "auth": {"custom": False}}

        assert rest_check_ids({"name": "demo", "rest": rest}) == [AUTHENTICATION_CHECK]

    @pytest.mark.parametrize(
        "auth", [{}, {"jwt": None}, {"custom": False}], ids=["empty", "null-jwt", "custom-false"]
    )
    def test_a_service_auth_replacing_the_api_one_with_none_fails_e001(
        self,
        deploy_report: DeployReportFactory,
        rest_interface: RestInterfaceFactory,
        auth: dict[str, Any],
    ) -> None:
        services = {
            "public": lambda_service({"source": "http", "interfaces": ["Orders"]}),
            "admin": lambda_service({"source": "http", "interfaces": ["Admin"], "auth": auth}),
        }
        document = {"app": {"rest": _CUSTOM_AUTH}, "services": services}
        served = (
            rest_interface(GET_USER, prefix="/orders", name="Orders"),
            rest_interface(GET_USER, prefix="/admin", name="Admin"),
        )

        report = deploy_report(
            ConfigContext.from_dict(document), scan=partial(AppComponents.from_classes, served)
        )

        (result,) = [r for r in report.results if r.id == AUTHENTICATION_CHECK]
        assert result.message.endswith("is set in services.admin.trigger.auth.")

    def test_the_authentication_hint_addresses_only_the_failing_service(
        self, deploy_report: DeployReportFactory, rest_interface: RestInterfaceFactory
    ) -> None:
        admin = rest_interface(GET_USER, prefix="/admin", name="Admin")
        jwt = {"secret": "${secrets:jwt}", **_TOKEN_SCOPE}
        trigger = {"source": "http", "interfaces": ["Admin"], "auth": {}}
        document = {
            "app": {"rest": {**NO_DOCS, "auth": {"jwt": jwt}}},
            "services": {"admin": lambda_service(trigger)},
        }

        report = deploy_report(
            ConfigContext.from_dict(document), scan=partial(AppComponents.from_classes, (admin,))
        )

        (finding,) = [r for r in report.results if r.id == AUTHENTICATION_CHECK]
        assert (
            finding.message.endswith("is set in services.admin.trigger.auth."),
            "app.rest.auth" in finding.message,
            "app.rest.auth" in finding.hint,
        ) == (True, False, False)

    def test_a_service_auth_naming_a_mechanism_passes_e001(
        self, deploy_report: DeployReportFactory, rest_interface: RestInterfaceFactory
    ) -> None:
        trigger = {
            "source": "http",
            "interfaces": ["Admin"],
            "auth": {"jwt": {"secret": "${secrets:jwt}"}},
        }
        services = {"admin": lambda_service(trigger)}
        document = {"app": {"rest": _CUSTOM_AUTH}, "services": services}
        admin = rest_interface(GET_USER, prefix="/admin", name="Admin")

        report = deploy_report(
            ConfigContext.from_dict(document), scan=partial(AppComponents.from_classes, (admin,))
        )

        assert AUTHENTICATION_CHECK not in [r.id for r in report.results]

    def test_the_default_documentation_urls_publish_the_schema(
        self, rest_check_ids: RestCheckIds
    ) -> None:
        rest = {"auth": {"jwt": {"secret": "${secrets:jwt}", **_TOKEN_SCOPE}}}

        assert rest_check_ids({"name": "demo", "rest": rest}) == [SCHEMA_CHECK]

    @pytest.mark.parametrize("still_published", ["docs_url", "redoc_url", "openapi_url"])
    def test_any_documentation_url_left_on_warns_naming_it(
        self, deploy_report: DeployReportFactory, still_published: str
    ) -> None:
        rest = {
            **NO_DOCS,
            still_published: "/somewhere",
            "auth": {"jwt": {"secret": "${secrets:jwt}"}},
        }

        report = deploy_report(ConfigContext.from_dict({"app": {"rest": rest}}))

        (result,) = [r for r in report.results if r.id == SCHEMA_CHECK]
        assert f"app.rest.{still_published}" in result.message


class TestMetricsExposureCheck:
    @pytest.mark.parametrize(
        ("prometheus", "expected"),
        [
            pytest.param({"enabled": True}, _METRICS_FINDINGS, id="public-by-default"),
            pytest.param({"enabled": True, "public": False}, [], id="private"),
            pytest.param({}, [], id="disabled-by-default"),
            pytest.param({"enabled": "${oc.env:METRICS}"}, _METRICS_FINDINGS, id="placeholder"),
            pytest.param(
                {"enabled": True, "public": "false"}, _METRICS_FINDINGS, id="quoted-false"
            ),
        ],
    )
    def test_metrics_are_reported_unless_disabled_or_private(
        self, rest_check_ids: RestCheckIds, prometheus: dict[str, Any], expected: list[str]
    ) -> None:
        findings = rest_check_ids(
            {"name": "demo", "rest": _CUSTOM_AUTH}, observability={"prometheus": prometheus}
        )

        assert findings == expected

    @pytest.mark.parametrize(
        ("app_entry", "expected"),
        [
            pytest.param({}, [], id="lambda-only"),
            pytest.param({"entry": "fastapi"}, _METRICS_FINDINGS, id="fastapi-and-lambda"),
        ],
    )
    def test_metrics_require_a_fastapi_surface(
        self, rest_check_ids: RestCheckIds, app_entry: dict[str, str], expected: list[str]
    ) -> None:
        findings = rest_check_ids(
            {"name": "demo", "rest": _CUSTOM_AUTH, **app_entry},
            observability={"prometheus": {"enabled": True}},
            **_HTTP_SERVICE,
        )

        assert findings == expected


class TestWritableSqlEndpointCheck:
    _FINDINGS = ["loom.rest.W005"]

    @pytest.mark.parametrize(
        ("connection_flags", "enabled", "other_sections", "expected"),
        [
            pytest.param({"readonly": False}, True, {}, _FINDINGS, id="writable"),
            pytest.param({}, True, {}, [], id="readonly-by-default"),
            pytest.param({"readonly": False}, False, {}, [], id="disabled"),
            pytest.param({"readonly": "${oc.env:READONLY}"}, True, {}, _FINDINGS, id="placeholder"),
            pytest.param({"readonly": "false"}, True, {}, _FINDINGS, id="quoted-false"),
            pytest.param({"readonly": 0}, True, {}, _FINDINGS, id="readonly-zero"),
            pytest.param({"readonly": False}, 0, {}, _FINDINGS, id="enabled-zero"),
            pytest.param(
                {"readonly": False},
                True,
                _HTTP_SERVICE,
                [],
                id="lambda-only",
            ),
        ],
    )
    def test_deploy_report_warns_when_sql_endpoints_can_write(
        self,
        rest_check_ids: RestCheckIds,
        connection_flags: dict[str, object],
        enabled: bool | int,
        other_sections: dict[str, object],
        expected: list[str],
    ) -> None:
        connection = {**connection_flags, "sql_endpoint": {"enabled": enabled}}

        findings = rest_check_ids(
            {"rest": _CUSTOM_AUTH},
            sql={"connections": {"analytics": connection}},
            **other_sections,
        )

        assert findings == expected

    def test_deploy_report_names_writable_sql_connections_in_order(
        self, deploy_report: DeployReportFactory
    ) -> None:
        writable = {"readonly": False, "sql_endpoint": {"enabled": True}}
        document = {
            "app": {"rest": _CUSTOM_AUTH},
            "sql": {
                "connections": {"b": writable, "c": {**writable, "readonly": True}, "a": writable}
            },
        }

        report = deploy_report(ConfigContext.from_dict(document))

        assert [warning.message for warning in report.warnings] == [
            "enabled SQL endpoints can write through sql.connections.a, sql.connections.b."
        ]


class TestCreateAppInADeployedEnvironment:
    def test_without_a_selector_the_app_starts_as_production_and_fails_loudly(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        config = write_project(tmp_path, rest=NO_DOCS)
        monkeypatch.delenv(ENVIRONMENT_VARIABLE, raising=False)

        with pytest.raises(DeployCheckError) as caught:
            create_app(config)

        assert AUTHENTICATION_CHECK in str(caught.value)
        assert f"{ENVIRONMENT_VARIABLE}=local" in str(caught.value)

    def test_a_local_environment_runs_no_check(self, tmp_path: Path) -> None:
        app = create_app(write_project(tmp_path), environment="local")

        assert app.title == "Loom API"

    def test_an_authenticator_declared_as_custom_starts_in_production(
        self, tmp_path: Path, signed_cursors: SignedCursors, auth_installer: AuthInstaller
    ) -> None:
        path = write_project(
            tmp_path,
            rest=_CUSTOM_AUTH,
            settings=signed_cursors.settings,
            sections={"secrets": signed_cursors.secrets},
            packages=(auth_installer.package(HeaderAuthenticator()),),
        )

        app = create_app(path, environment=_PRODUCTION)

        assert app.title == "Loom API"

    def test_a_warning_is_logged_and_the_app_starts(
        self,
        tmp_path: Path,
        signed_cursors: SignedCursors,
        caplog: pytest.LogCaptureFixture,
        auth_installer: AuthInstaller,
    ) -> None:
        path = write_project(
            tmp_path,
            rest={"auth": CUSTOM_AUTH},
            settings=signed_cursors.settings,
            sections={"secrets": signed_cursors.secrets},
            packages=(auth_installer.package(HeaderAuthenticator()),),
        )

        with caplog.at_level(logging.WARNING, logger=_CHECKS_LOGGER):
            create_app(path, environment="staging")

        assert any(SCHEMA_CHECK in text for text in CapturedLog(caplog).rendered())

    def test_a_silenced_error_lets_the_app_start_and_is_logged(
        self, tmp_path: Path, signed_cursors: SignedCursors, caplog: pytest.LogCaptureFixture
    ) -> None:
        config = write_project(
            tmp_path,
            rest=NO_DOCS,
            settings=signed_cursors.settings,
            sections={
                "checks": {"silenced": [AUTHENTICATION_CHECK]},
                "secrets": signed_cursors.secrets,
            },
        )

        with caplog.at_level(logging.WARNING, logger=_CHECKS_LOGGER):
            create_app(config, environment=_PRODUCTION)

        silenced = CapturedLog(caplog).rendered(ChecksEvent.DEPLOY_SILENCED)
        assert any(AUTHENTICATION_CHECK in text for text in silenced)


class TestCursorSigningCheck:
    """``loom.cursors.E001`` at startup: the fixture app opts out with ``signing: ephemeral``."""

    def test_a_deployed_app_with_ephemeral_cursors_fails_naming_the_check(
        self, tmp_path: Path, auth_installer: AuthInstaller
    ) -> None:
        path = write_project(
            tmp_path, rest=_CUSTOM_AUTH, packages=(auth_installer.package(HeaderAuthenticator()),)
        )

        with pytest.raises(DeployCheckError) as caught:
            create_app(path, environment=_PRODUCTION)

        assert [result.id for result in caught.value.results] == [CURSOR_SIGNING_CHECK]

    def test_silencing_the_check_lets_the_app_start_and_is_logged(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture, auth_installer: AuthInstaller
    ) -> None:
        path = write_project(
            tmp_path,
            rest=_CUSTOM_AUTH,
            sections={"checks": {"silenced": [CURSOR_SIGNING_CHECK]}},
            packages=(auth_installer.package(HeaderAuthenticator()),),
        )

        with caplog.at_level(logging.WARNING, logger=_CHECKS_LOGGER):
            create_app(path, environment=_PRODUCTION)

        silenced = CapturedLog(caplog).rendered(ChecksEvent.DEPLOY_SILENCED)
        assert any(CURSOR_SIGNING_CHECK in text for text in silenced)


class TestOverridesFromVariables:
    def test_an_override_switching_off_authentication_stops_startup(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        config = write_project(tmp_path, rest={**NO_DOCS, "auth": {"custom": True}})
        monkeypatch.setenv("LOOM__APP__REST__AUTH__CUSTOM", "false")

        with pytest.raises(
            ConfigError,
            match="LOOM__APP__REST__AUTH__CUSTOM sets 'app.rest.auth.custom', which is not "
            "overridable in 'production'",
        ):
            create_app(config, environment=_PRODUCTION)

    def test_an_override_reaches_the_application(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        config = write_project(tmp_path)
        monkeypatch.setenv("LOOM__APP__REST__TITLE", "From A Variable")

        app = create_app(config, environment="local")

        assert app.title == "From A Variable"

    @pytest.mark.parametrize(
        ("variable", "typo"),
        [
            ("LOOM__APP__REST__DOCS_ULR", "docs_ulr"),
            ("LOOM__APP__REST__OPENAPI_ULR", "openapi_ulr"),
            ("LOOM__APP__REST__CORS__ALLOW_ORIGNS", "allow_origns"),
            ("LOOM__OBSERVABILITY__LOG__ENABLD", "enabld"),
            ("LOOM__OBSERVABILITY__OTEL__ENABLD", "enabld"),
        ],
        ids=["docs_url", "openapi_url", "cors_allow_origins", "log_enabled", "otel_enabled"],
    )
    def test_a_deep_typo_under_app_rest_or_observability_stops_startup(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, variable: str, typo: str
    ) -> None:
        config = write_project(tmp_path)
        monkeypatch.setenv(variable, "null")

        with pytest.raises(ConfigError, match=typo):
            create_app(config, environment="local")

    def test_a_misspelt_key_inside_a_known_section_stops_startup(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        config = write_project(tmp_path)
        monkeypatch.setenv("LOOM__OBSERVABILITY__LOG__LEVLE", "DEBUG")

        with pytest.raises(ConfigError, match="levle"):
            create_app(config, environment="local")


class TestCreateAppFromAConfigDirectory:
    def test_the_overlay_of_the_environment_overrides_the_base(self, config_dir: Path) -> None:

        app = create_app(config_dir=str(config_dir), environment="local")

        assert app.title == "Local API"

    def test_the_variable_selects_the_overlay(
        self, config_dir: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv(ENVIRONMENT_VARIABLE, "local")

        app = create_app(config_dir=str(config_dir))

        assert app.title == "Local API"

    def test_files_and_a_directory_together_are_refused(self, config_dir: Path) -> None:
        base = str(config_dir / "base.yaml")

        with pytest.raises(ConfigError, match="config_dir"):
            create_app(base, config_dir=str(config_dir))

    def test_no_configuration_at_all_names_the_default_sources(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.delenv("LOOM_CONFIG_DIR", raising=False)
        monkeypatch.chdir(tmp_path)

        with pytest.raises(ConfigError, match="LOOM_CONFIG_DIR"):
            create_app()


_ENVIRONMENT_APP = '''\
"""Fixture app whose use case injects the resolved environment."""

from __future__ import annotations

from typing import Any

from loom.core.environment import Environment
from loom.core.model import BaseModel, ColumnField
from loom.core.use_case.use_case import UseCase
from loom.rest.model import RestInterface, RestRoute


class EnvironmentRecord(BaseModel):
    __tablename__ = "environment_records_fixture"

    id: int = ColumnField(primary_key=True, autoincrement=True)


class CurrentEnvironment(UseCase[EnvironmentRecord, str]):
    def __init__(self, environment: Environment) -> None:
        super().__init__()
        self._environment = environment

    async def execute(self, **kwargs: Any) -> str:
        return str(self._environment)


class EnvironmentInterface(RestInterface[str]):
    prefix = "/environment"
    routes = (RestRoute(use_case=CurrentEnvironment, method="GET", path="/"),)
'''


class TestApplicationModuleChecks:
    def test_the_checks_of_the_application_modules_run_from_its_code_path(
        self, tmp_path: Path
    ) -> None:
        check = write_failing_check_module(tmp_path)
        area, key = check.trigger.split(".")
        checks = {**check.checks_section(), "silenced": [AUTHENTICATION_CHECK]}
        config = write_project(
            tmp_path, rest=NO_DOCS, sections={"checks": checks, area: {key: True}}
        )

        with pytest.raises(DeployCheckError, match=check.check_id):
            create_app(config, environment=_PRODUCTION)


class TestUnknownConfigurationKeys:
    def test_a_removed_logger_key_stops_startup(self, tmp_path: Path) -> None:
        observability = {"log": {"environment": "dev"}}
        config = write_project(tmp_path, observability=observability)

        with pytest.raises(ConfigError, match="environment"):
            create_app(config, environment="local")

    def test_a_misspelt_celery_key_stops_startup(self, tmp_path: Path) -> None:
        config = write_project(
            tmp_path, rest=NO_DOCS, sections={"celery": {"broker_urll": "memory://"}}
        )

        with pytest.raises(ConfigError, match="broker_urll"):
            create_app(config, environment="local")


class TestUseCaseReceivesTheResolvedEnvironment:
    def test_a_use_case_injects_the_resolved_environment(self, tmp_path: Path) -> None:
        module = "loom_environment_fixture_app"
        package = tmp_path / module
        package.mkdir()
        (package / "__init__.py").write_text(_ENVIRONMENT_APP, encoding="utf-8")
        config = tmp_path / "app.yaml"
        config.write_text(
            yaml.safe_dump(
                {
                    "app": {
                        "name": "environment-demo",
                        "code_path": ".",
                        "packages": [module],
                    },
                    "stores": {
                        "default": {"backend": "sqlalchemy", "url": "sqlite+aiosqlite:///"},
                        "settings": {"cursors": {"signing": "ephemeral"}},
                    },
                    # The default "signed" needs a key; in local no deploy
                    # check runs.
                }
            ),
            encoding="utf-8",
        )

        with TestClient(create_app(str(config), environment="local")) as client:
            response = client.get("/environment/")

        assert response.json() == "local"


class TestAudienceAndIssuerChecks:
    def test_a_jwt_without_audience_or_issuer_fails_both_checks(
        self, rest_check_ids: RestCheckIds
    ) -> None:
        rest = {**NO_DOCS, "auth": {"jwt": {"secret": "${secrets:jwt}"}}}

        assert rest_check_ids({"name": "d", "rest": rest}) == [
            AUDIENCE_CHECK,
            ISSUER_CHECK,
        ]

    def test_a_jwt_naming_both_passes(self, rest_check_ids: RestCheckIds) -> None:
        jwt = {"secret": "${secrets:jwt}", "audience": "api", "issuer": "${oc.env:ISSUER}"}

        assert rest_check_ids({"name": "d", "rest": {**NO_DOCS, "auth": {"jwt": jwt}}}) == []

    def test_the_client_of_a_provider_stands_for_the_audience(
        self, rest_check_ids: RestCheckIds
    ) -> None:
        jwt = {"provider": "cognito", "client": "shop-web", "issuer": "${oc.env:ISSUER}"}

        assert rest_check_ids({"name": "d", "rest": {**NO_DOCS, "auth": {"jwt": jwt}}}) == []

    def test_a_custom_authenticator_is_not_judged(self, rest_check_ids: RestCheckIds) -> None:
        assert rest_check_ids({"name": "d", "rest": {**NO_DOCS, "auth": {"custom": True}}}) == []

    def test_a_lambda_service_jwt_is_judged_too(
        self, rest_check_ids: RestCheckIds, rest_interface: RestInterfaceFactory
    ) -> None:
        jwt = {"secret": "${secrets:jwt}", "audience": "api", "issuer": "gw"}
        service = lambda_service(
            {
                "source": "http",
                "interfaces": ["a"],
                "auth": {"jwt": {"secret": "${secrets:jwt}"}},
            }
        )
        served = rest_interface(GET_USER, name="a")

        assert rest_check_ids(
            {"name": "d", "rest": {**NO_DOCS, "auth": {"jwt": jwt}}},
            scan=partial(AppComponents.from_classes, (served,)),
            **{"services": {"f": service}},
        ) == [AUDIENCE_CHECK, ISSUER_CHECK]
