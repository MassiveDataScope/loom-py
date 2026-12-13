"""Deploy checks: a registry of id-tagged checks run at startup when deployed.

Each check has a stable id ``<area>.<E|W><nnn>``. In production and staging an
error fails startup and a warning is logged; ``checks.silenced`` lists the ids
accepted on purpose, and the startup log says which ones they are.
"""

from __future__ import annotations

import logging
from importlib.metadata import EntryPoint
from pathlib import Path
from typing import Any

import pytest

from loom.core.checks import (
    DEPLOY_CHECKS_GROUP,
    CheckLevel,
    CheckRun,
    CheckScope,
    CheckSet,
    ChecksEvent,
    DeployCheckError,
    Finding,
    InstalledChecks,
    SkipReason,
)
from loom.core.config import ConfigContext
from loom.core.config.errors import ConfigError
from loom.core.environment import Environment
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.testing import make
from tests.helpers.deploy_checks import (
    BILLING,
    BILLING_WITHOUT_ITS_GATEWAY,
    ONLY_BILLING,
    REST_WITHOUT_ITS_MODULE,
    SHIPPING,
    UNLOADABLE_BILLING,
    write_failing_check_module,
)
from tests.helpers.installed import LoadedEntryPoint, environment_entry_points
from tests.helpers.loggers import CapturedLog

_ERROR_ID = "loom.sample.E001"
_WARNING_ID = "loom.sample.W001"
_LOGGER = "loom.core.checks"


def _registry(*, error: bool = True, warning: bool = True) -> CheckSet:
    registry = CheckSet()

    @registry.register(_ERROR_ID)
    def _error_check(config: ConfigContext) -> Finding | None:
        if not error or config.has("sample.safe"):
            return None
        return Finding(message="sample is unsafe", hint="set sample.safe")

    @registry.register(_WARNING_ID)
    def _warning_check(config: ConfigContext) -> Finding | None:
        del config
        return Finding(message="sample is loud", hint="quiet it") if warning else None

    return registry


def _config(**raw: Any) -> ConfigContext:
    return ConfigContext.from_dict(raw)


class TestRegistry:
    @pytest.mark.parametrize(
        "check_id",
        ["E001", "loom.sample.X001", "loom.sample.E01", "Loom.sample.E001", "loom..E001"],
    )
    def test_an_id_outside_the_scheme_is_refused(self, check_id: str) -> None:
        registry = CheckSet()

        with pytest.raises(ValueError, match="check id"):
            registry.register(check_id)

    def test_an_id_registered_twice_is_refused(self) -> None:
        registry = _registry()

        with pytest.raises(ValueError, match="already registered"):
            registry.register(_ERROR_ID)

    def test_an_application_registers_under_its_own_area(self) -> None:
        registry = CheckSet()
        finding = make(Finding, message="sandbox gateway", hint="use the live one")
        registry.register("billing.invoices.W001")(lambda config: finding)

        report = make(
            CheckRun, config=_config(), installed=environment_entry_points(), application=registry
        ).run()

        assert [r.id for r in report.results] == ["billing.invoices.W001"]


class TestInstalledChecks:
    def test_the_path_is_the_name_of_the_entry_point(self) -> None:
        assert InstalledChecks(BILLING).path == "billing"

    def test_loom_registers_its_own_check_sets_by_path(
        self, installed: InstalledEntryPoints
    ) -> None:
        names = set(installed.names(DEPLOY_CHECKS_GROUP))

        assert {
            "observability.log",
            "stores",
            "stores.settings.cursors",
            "app.rest",
        } <= names

    def test_a_missing_module_of_loom_propagates_unchanged(self) -> None:
        with pytest.raises(ModuleNotFoundError) as caught:
            InstalledChecks(REST_WITHOUT_ITS_MODULE).load()

        assert caught.value.name == "loom.x"

    def test_a_missing_third_party_module_is_a_config_error_naming_path_and_module(self) -> None:
        with pytest.raises(ConfigError, match=r"billing.*'acme_gateway'.*--skip billing"):
            InstalledChecks(BILLING_WITHOUT_ITS_GATEWAY).load()

    def test_the_extras_that_install_the_module_are_named(
        self, billing_of_a_distribution: EntryPoint
    ) -> None:
        with pytest.raises(ConfigError) as caught:
            InstalledChecks(billing_of_a_distribution).load()

        message = str(caught.value)
        assert "billing" in message
        assert "'acme_gateway'" in message
        assert "acme-billing[gateway]" in message
        assert "acme-billing[sandbox]" in message


class TestCheckScope:
    @pytest.mark.parametrize(
        ("scope", "raw", "reason"),
        [
            (CheckScope(), {"billing": {}}, None),
            (CheckScope(), {}, SkipReason.NOT_DECLARED),
            (CheckScope(required=frozenset({"billing"})), {}, None),
            (CheckScope(excluded=frozenset({"billing"})), {"billing": {}}, SkipReason.EXCLUDED),
            (
                CheckScope(required=frozenset({"billing"}), excluded=frozenset({"billing"})),
                {},
                SkipReason.EXCLUDED,
            ),
        ],
        ids=["declared", "not-declared", "required", "excluded", "excluded-beats-required"],
    )
    def test_the_reason_a_path_is_skipped(
        self, scope: CheckScope, raw: dict[str, Any], reason: SkipReason | None
    ) -> None:
        assert scope.skip_reason("billing", _config(**raw)) is reason

    def test_a_process_serving_no_http_excludes_app_rest(self) -> None:
        scope = CheckScope.without_rest()

        assert scope.skip_reason("app.rest", _config(app={"rest": {}})) is SkipReason.EXCLUDED


class TestInstalledSetsRun:
    def test_a_declared_path_runs_and_is_listed_under_checked(self) -> None:

        report = make(
            CheckRun,
            config=_config(billing={"gateway": "sandbox"}),
            installed=ONLY_BILLING,
            application=CheckSet(),
        ).run()

        assert [r.id for r in report.results] == ["billing.gateway.E001"]
        assert report.checked == ("billing",)
        assert report.skipped == ()

    def test_an_undeclared_path_is_skipped_and_its_entry_is_never_loaded(self) -> None:
        report = make(
            CheckRun, config=_config(), installed=UNLOADABLE_BILLING, application=CheckSet()
        ).run()

        assert [s.describe() for s in report.skipped] == ["billing (not declared)"]
        assert report.checked == ()

    def test_a_declared_path_the_process_excludes_is_left_out_by_the_process(self) -> None:
        scope = CheckScope(excluded=frozenset({"billing"}))

        report = make(
            CheckRun, config=_config(billing={}), installed=ONLY_BILLING, application=CheckSet()
        ).run(scope)

        assert [s.describe() for s in report.skipped] == ["billing (left out by the process)"]

    def test_a_used_path_missing_a_third_party_module_fails_whatever_is_silenced(self) -> None:
        config = _config(billing={}, checks={"silenced": ["billing.gateway.E001"]})

        with pytest.raises(ConfigError, match="billing"):
            make(
                CheckRun, config=config, installed=UNLOADABLE_BILLING, application=CheckSet()
            ).run()

    def test_the_same_id_in_two_sets_is_refused(self) -> None:
        both = InstalledEntryPoints([BILLING, SHIPPING])

        with pytest.raises(ValueError, match="registered by two check sets"):
            make(
                CheckRun,
                config=_config(billing={}, shipping={}),
                installed=both,
                application=CheckSet(),
            ).run()

    def test_each_run_scopes_its_own_configuration(self) -> None:

        first = make(
            CheckRun, config=_config(billing={}), installed=ONLY_BILLING, application=CheckSet()
        ).run()
        second = make(
            CheckRun, config=_config(), installed=ONLY_BILLING, application=CheckSet()
        ).run()

        assert [r.id for r in first.results] == ["billing.gateway.E001"]
        assert second.results == ()

    @pytest.mark.parametrize("environment", [Environment.DEVELOPMENT, Environment.TEST])
    def test_a_local_environment_loads_no_check_set(self, environment: Environment) -> None:
        report = make(
            CheckRun,
            config=_config(billing={}),
            installed=UNLOADABLE_BILLING,
            environment=environment,
            application=CheckSet(),
        ).enforce()

        assert report is None


class TestRunDeployChecks:
    def test_modules_are_imported_before_silenced_ids_are_validated(self) -> None:
        config = _config(checks={"modules": ["missing_checks_module"], "silenced": ["E001"]})

        with pytest.raises(ConfigError, match="checks.modules entry 'missing_checks_module'"):
            make(CheckRun, config=config, installed=environment_entry_points()).run()

    def test_the_level_comes_from_the_id(self) -> None:
        report = make(
            CheckRun,
            config=_config(),
            installed=environment_entry_points(),
            application=_registry(),
        ).run()

        assert {(r.id, r.level) for r in report.results} == {
            (_ERROR_ID, CheckLevel.ERROR),
            (_WARNING_ID, CheckLevel.WARNING),
        }

    def test_a_check_that_finds_nothing_reports_nothing(self) -> None:
        report = make(
            CheckRun,
            config=_config(sample={"safe": True}),
            installed=environment_entry_points(),
            application=_registry(),
        ).run()

        assert [r.id for r in report.results] == [_WARNING_ID]

    def test_a_silenced_id_does_not_run_and_is_reported_as_silenced(self) -> None:
        config = _config(checks={"silenced": [_ERROR_ID]})

        report = make(
            CheckRun, config=config, installed=environment_entry_points(), application=_registry()
        ).run()

        assert [r.id for r in report.results] == [_WARNING_ID]
        assert report.silenced == (_ERROR_ID,)

    def test_a_silenced_entry_outside_the_id_scheme_is_a_config_error(self) -> None:
        config = _config(checks={"silenced": ["E001"]})

        registry = _registry()

        with pytest.raises(ConfigError, match="'E001'"):
            make(
                CheckRun, config=config, installed=environment_entry_points(), application=registry
            ).run()


class TestEnforceDeployChecks:
    @pytest.mark.parametrize("environment", [Environment.DEVELOPMENT, Environment.TEST])
    def test_local_environments_run_no_check_and_say_so_once(
        self,
        environment: Environment,
        installed: InstalledEntryPoints,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        with caplog.at_level(logging.WARNING, logger=_LOGGER):
            report = make(
                CheckRun,
                config=_config(),
                installed=installed,
                environment=environment,
                application=_registry(),
            ).enforce()

        (skipped,) = CapturedLog(caplog).rendered(ChecksEvent.DEPLOY_SKIPPED)
        assert report is None
        assert str(environment) in skipped

    @pytest.mark.parametrize("environment", [Environment.PRODUCTION, Environment.STAGING])
    def test_an_error_fails_startup_in_a_deployed_environment(
        self, environment: Environment, installed: InstalledEntryPoints
    ) -> None:
        config = _config()
        registry = _registry()

        with pytest.raises(DeployCheckError) as caught:
            make(
                CheckRun,
                config=config,
                installed=installed,
                environment=environment,
                application=registry,
            ).enforce()

        message = str(caught.value)
        assert [r.id for r in caught.value.results] == [_ERROR_ID]
        assert f"{_ERROR_ID}: sample is unsafe" in message
        assert "set sample.safe" in message
        assert f"'{environment}'" in message
        assert "LOOM_ENV=development" in message
        assert "checks.silenced" in message

    def test_a_warning_is_logged_and_startup_goes_on(
        self, installed: InstalledEntryPoints, caplog: pytest.LogCaptureFixture
    ) -> None:
        with caplog.at_level(logging.WARNING, logger=_LOGGER):
            report = make(
                CheckRun,
                config=_config(sample={"safe": True}),
                installed=installed,
                environment=Environment.PRODUCTION,
                application=_registry(),
            ).enforce()

        assert report is not None
        assert [r.id for r in report.results] == [_WARNING_ID]
        assert any(
            _WARNING_ID in text for text in CapturedLog(caplog).rendered(ChecksEvent.DEPLOY_WARNED)
        )

    def test_the_silenced_ids_are_logged_as_a_warning(
        self, installed: InstalledEntryPoints, caplog: pytest.LogCaptureFixture
    ) -> None:
        config = _config(checks={"silenced": [_ERROR_ID]})

        with caplog.at_level(logging.WARNING, logger=_LOGGER):
            make(
                CheckRun,
                config=config,
                installed=installed,
                environment=Environment.STAGING,
                application=_registry(),
            ).enforce()

        log = CapturedLog(caplog)
        assert log.levels(ChecksEvent.DEPLOY_SILENCED) == [logging.WARNING]
        assert _ERROR_ID in log.rendered(ChecksEvent.DEPLOY_SILENCED)[0]


class TestRunCheck:
    def test_run_and_config_checks_receive_their_declared_input(self) -> None:
        registry = CheckSet()
        config = _config()
        run = make(
            CheckRun, config=config, installed=InstalledEntryPoints([]), application=registry
        )
        received: list[CheckRun | ConfigContext] = []
        registry.register_run_check("orders.W001")(lambda current: received.append(current))
        registry.register("orders.W002")(lambda current: received.append(current))

        run.run()

        assert received == [run, config]

    @pytest.mark.parametrize(
        ("checks", "scope"),
        [
            ({"silenced": ["orders.W001"]}, make(CheckScope)),
            ({}, make(CheckScope, excluded=frozenset({"orders"}))),
        ],
        ids=["silenced", "excluded"],
    )
    def test_a_run_check_is_lazy(self, checks: dict[str, object], scope: CheckScope) -> None:
        registry = CheckSet()
        registry.register_run_check("orders.W001")(lambda run: pytest.fail("check ran"))
        entry = LoadedEntryPoint("orders", DEPLOY_CHECKS_GROUP, registry)
        run = make(
            CheckRun,
            config=_config(orders={}, checks=checks),
            installed=InstalledEntryPoints([entry]),
        )

        assert run.run(scope).results == ()


class TestApplicationCheckModules:
    def test_a_listed_module_is_imported_and_its_checks_run(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        check = write_failing_check_module(tmp_path)
        monkeypatch.syspath_prepend(str(check.directory))
        area, key = check.trigger.split(".")
        config = _config(checks=check.checks_section(), **{area: {key: True}})

        report = make(CheckRun, config=config, installed=environment_entry_points()).run()

        assert [r.id for r in report.results if r.id.startswith(area)] == [check.check_id]

    def test_a_module_failing_at_import_is_a_config_error(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        (tmp_path / "broken_checks_module.py").write_text("raise RuntimeError('boom')\n")
        monkeypatch.syspath_prepend(str(tmp_path))
        config = _config(checks={"modules": ["broken_checks_module"]})

        with pytest.raises(ConfigError, match="broken_checks_module"):
            make(CheckRun, config=config, installed=InstalledEntryPoints([])).run()

    def test_a_module_that_cannot_be_imported_is_a_config_error(self) -> None:
        config = _config(checks={"modules": ["no_such_package.checks"]})

        with pytest.raises(ConfigError, match="no_such_package.checks"):
            make(CheckRun, config=config, installed=InstalledEntryPoints([])).run()

    def test_an_unknown_key_under_checks_is_a_config_error(self) -> None:
        config = _config(checks={"silence": [_ERROR_ID]})

        with pytest.raises(ConfigError, match="silence"):
            make(CheckRun, config=config, installed=InstalledEntryPoints([])).run()


class TestChecksPlaceholders:
    @pytest.mark.parametrize(
        "checks",
        [
            {"silenced": ["${oc.env:SILENCED}"]},
            {"modules": ["${oc.env:CHECK_MODULE}"]},
            {"silenced": "${shared.silenced}"},
        ],
    )
    def test_a_placeholder_in_the_checks_section_is_a_config_error(
        self, checks: dict[str, Any]
    ) -> None:
        config = _config(checks=checks, shared={"silenced": [_ERROR_ID]})

        with pytest.raises(ConfigError, match="the checks section holds a placeholder"):
            make(CheckRun, config=config, installed=InstalledEntryPoints([])).run()
