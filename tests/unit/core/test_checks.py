"""Deploy checks: a registry of id-tagged checks run at startup when deployed.

Each check has a stable id ``<area>.<E|W><nnn>``. In a deployed environment an
error fails startup and a warning is logged; ``checks.silenced`` lists the ids
accepted on purpose, and the startup log says which ones they are.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, replace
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
from loom.core.discovery.base import AppComponents
from loom.core.environment import Environment
from loom.core.errors import InvalidUse, InvalidValue
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.testing import make
from tests.helpers.deploy_checks import (
    BILLING,
    BILLING_WITHOUT_ITS_GATEWAY,
    ONLY_BILLING,
    REST_WITHOUT_ITS_MODULE,
    SHIPPING,
    UNLOADABLE_BILLING,
    CheckCalls,
    DeployReportFactory,
    write_failing_check_module,
)
from tests.helpers.installed import LoadedEntryPoint
from tests.helpers.loggers import CapturedLog, CapturingHandler

_ERROR_ID = "loom.sample.E001"
_ORDERS_CHECK = "orders.W001"
_ORDERS_UNREADABLE = ConfigError("the orders cannot be read")
_WARNING_ID = "loom.sample.W001"
_LOGGER = "loom.core.checks"


@dataclass
class _UnhashableScan:
    def __call__(self) -> AppComponents:
        return AppComponents.from_classes(())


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

    @pytest.mark.parametrize(
        "first_method", ["register", "register_run_check"], ids=["config-first", "run-first"]
    )
    def test_deferred_decorators_cannot_replace_a_check(self, first_method: str) -> None:
        registry = CheckSet()
        config_check = registry.register(_ERROR_ID)
        run_check = registry.register_run_check(_ERROR_ID)
        decorators = {"register": config_check, "register_run_check": run_check}
        first = decorators.pop(first_method)
        (second,) = decorators.values()
        first(lambda _: None)
        registered = registry.items()

        with pytest.raises(InvalidValue, match="already registered"):
            second(lambda _: pytest.fail("duplicate check ran"))

        assert registry.items() == registered

    def test_an_application_registers_under_its_own_area(
        self, deploy_report: DeployReportFactory
    ) -> None:
        registry = CheckSet()
        finding = make(Finding, message="sandbox gateway", hint="use the live one")
        registry.register("billing.invoices.W001")(lambda config: finding)

        report = deploy_report(_config(), application=registry)

        assert [r.id for r in report.results] == ["billing.invoices.W001"]


class TestInstalledChecks:
    def test_the_path_is_the_name_of_the_entry_point(self) -> None:
        assert InstalledChecks(BILLING).path == "billing"

    def test_loom_registers_its_own_check_sets_by_path(
        self, installed: InstalledEntryPoints
    ) -> None:
        names = set(installed.names(DEPLOY_CHECKS_GROUP))

        assert {
            "app.entry_points",
            "observability.log",
            "storage",
            "stores",
            "stores.settings.cursors",
            "app.rest",
        } <= names

    def test_a_missing_module_of_loom_propagates_unchanged(self) -> None:
        checks = InstalledChecks(REST_WITHOUT_ITS_MODULE)

        with pytest.raises(ModuleNotFoundError) as caught:
            checks.load()

        assert caught.value.name == "loom.x"

    def test_a_missing_third_party_module_is_a_config_error_naming_path_and_module(self) -> None:
        checks = InstalledChecks(BILLING_WITHOUT_ITS_GATEWAY)

        with pytest.raises(ConfigError, match=r"billing.*'acme_gateway'.*--skip billing"):
            checks.load()

    def test_the_extras_that_install_the_module_are_named(
        self, billing_of_a_distribution: EntryPoint
    ) -> None:
        checks = InstalledChecks(billing_of_a_distribution)

        with pytest.raises(ConfigError) as caught:
            checks.load()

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
    def test_a_declared_path_runs_and_is_listed_under_checked(
        self, deploy_report: DeployReportFactory
    ) -> None:

        report = deploy_report(
            _config(billing={"gateway": "sandbox"}), installed=ONLY_BILLING, application=CheckSet()
        )

        assert [r.id for r in report.results] == ["billing.gateway.E001"]
        assert report.checked == ("billing",)
        assert report.skipped == ()

    def test_an_undeclared_path_is_skipped_and_its_entry_is_never_loaded(
        self, deploy_report: DeployReportFactory
    ) -> None:
        report = deploy_report(_config(), installed=UNLOADABLE_BILLING, application=CheckSet())

        assert [s.describe() for s in report.skipped] == ["billing (not declared)"]
        assert report.checked == ()

    def test_a_declared_path_the_process_excludes_is_left_out_by_the_process(
        self, deploy_report: DeployReportFactory
    ) -> None:
        scope = CheckScope(excluded=frozenset({"billing"}))

        report = deploy_report(
            _config(billing={}), installed=ONLY_BILLING, application=CheckSet(), scope=scope
        )

        assert [s.describe() for s in report.skipped] == ["billing (left out by the process)"]

    def test_a_used_path_missing_a_third_party_module_fails_whatever_is_silenced(
        self, deploy_report: DeployReportFactory
    ) -> None:
        config = _config(billing={}, checks={"silenced": ["billing.gateway.E001"]})

        with pytest.raises(ConfigError, match="billing"):
            deploy_report(config, installed=UNLOADABLE_BILLING, application=CheckSet())

    def test_the_same_id_in_two_sets_is_refused(self, deploy_report: DeployReportFactory) -> None:
        both = make(InstalledEntryPoints, entries=[BILLING, SHIPPING])
        config = _config(billing={}, shipping={})
        application = CheckSet()

        with pytest.raises(ValueError, match="registered by two check sets"):
            deploy_report(config, installed=both, application=application)

    def test_each_run_scopes_its_own_configuration(
        self, deploy_report: DeployReportFactory
    ) -> None:

        first = deploy_report(_config(billing={}), installed=ONLY_BILLING, application=CheckSet())
        second = deploy_report(_config(), installed=ONLY_BILLING, application=CheckSet())

        assert [r.id for r in first.results] == ["billing.gateway.E001"]
        assert second.results == ()

    @pytest.mark.parametrize("environment", [Environment.LOCAL, Environment.TEST])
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
    def test_modules_are_imported_before_silenced_ids_are_validated(
        self, deploy_report: DeployReportFactory
    ) -> None:
        config = _config(checks={"modules": ["missing_checks_module"], "silenced": ["E001"]})

        with pytest.raises(ConfigError, match="checks.modules entry 'missing_checks_module'"):
            deploy_report(config)

    def test_the_level_comes_from_the_id(self, deploy_report: DeployReportFactory) -> None:
        report = deploy_report(_config(), application=_registry())

        assert {(r.id, r.level) for r in report.results} == {
            (_ERROR_ID, CheckLevel.ERROR),
            (_WARNING_ID, CheckLevel.WARNING),
        }

    def test_a_check_that_finds_nothing_reports_nothing(
        self, deploy_report: DeployReportFactory
    ) -> None:
        report = deploy_report(_config(sample={"safe": True}), application=_registry())

        assert [r.id for r in report.results] == [_WARNING_ID]

    def test_a_silenced_id_does_not_run_and_is_reported_as_silenced(
        self, deploy_report: DeployReportFactory
    ) -> None:
        config = _config(checks={"silenced": [_ERROR_ID]})

        report = deploy_report(config, application=_registry())

        assert [r.id for r in report.results] == [_WARNING_ID]
        assert report.silenced == (_ERROR_ID,)

    def test_a_silenced_entry_outside_the_id_scheme_is_a_config_error(
        self, deploy_report: DeployReportFactory
    ) -> None:
        config = _config(checks={"silenced": ["E001"]})

        registry = _registry()

        with pytest.raises(ConfigError, match="'E001'"):
            deploy_report(config, application=registry)


class TestEnforceDeployChecks:
    def test_start_up_never_imports_the_etl_checks(self) -> None:
        unloadable = EntryPoint("storage", "acme_missing.checks:CHECKS", DEPLOY_CHECKS_GROUP)

        report = make(
            CheckRun,
            config=ConfigContext.from_dict({"storage": {}}),
            installed=make(InstalledEntryPoints, entries=[unloadable]),
            environment=Environment.PRODUCTION,
            application=CheckSet(),
        ).enforce()

        assert report is not None
        assert [skipped.path for skipped in report.skipped] == ["storage"]

    @pytest.mark.parametrize("environment", [Environment.LOCAL, Environment.TEST])
    def test_local_environments_run_no_check_and_say_so_once(
        self,
        environment: Environment,
        installed: InstalledEntryPoints,
        caplog: pytest.LogCaptureFixture,
        rendering: CapturingHandler,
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
        self._assert_enforce_attribution(rendering, ChecksEvent.DEPLOY_SKIPPED)

    @pytest.mark.parametrize("environment", [Environment.PRODUCTION, Environment.STAGING])
    def test_an_error_fails_startup_in_a_deployed_environment(
        self, environment: Environment, installed: InstalledEntryPoints
    ) -> None:
        config = _config()
        registry = _registry()

        run = make(
            CheckRun,
            config=config,
            installed=installed,
            environment=environment,
            application=registry,
        )

        with pytest.raises(DeployCheckError) as caught:
            run.enforce()

        message = str(caught.value)
        assert [r.id for r in caught.value.results] == [_ERROR_ID]
        assert f"{_ERROR_ID}: sample is unsafe" in message
        assert "set sample.safe" in message
        assert f"'{environment}'" in message
        assert "LOOM_ENV=local" in message
        assert "checks.silenced" in message

    def test_a_warning_is_logged_and_startup_goes_on(
        self,
        installed: InstalledEntryPoints,
        caplog: pytest.LogCaptureFixture,
        rendering: CapturingHandler,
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
        self._assert_enforce_attribution(rendering, ChecksEvent.DEPLOY_WARNED)

    def test_the_silenced_ids_are_logged_as_a_warning(
        self,
        installed: InstalledEntryPoints,
        caplog: pytest.LogCaptureFixture,
        rendering: CapturingHandler,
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
        self._assert_enforce_attribution(rendering, ChecksEvent.DEPLOY_SILENCED)

    def _assert_enforce_attribution(self, rendering: CapturingHandler, event: ChecksEvent) -> None:
        (fields,) = rendering.named(event)
        assert fields["code.function.name"] == "enforce"


class TestRunCheck:
    def test_run_and_config_checks_receive_their_declared_input(self) -> None:
        registry = CheckSet()
        config = _config()
        run = make(
            CheckRun,
            config=config,
            installed=make(InstalledEntryPoints, entries=[]),
            application=registry,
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
    def test_a_run_check_is_lazy(
        self, deploy_report: DeployReportFactory, checks: dict[str, object], scope: CheckScope
    ) -> None:
        registry = CheckSet()
        registry.register_run_check("orders.W001")(lambda run: pytest.fail("check ran"))
        entry = LoadedEntryPoint("orders", DEPLOY_CHECKS_GROUP, registry)
        report = deploy_report(
            _config(orders={}, checks=checks),
            installed=make(InstalledEntryPoints, entries=[entry]),
            scope=scope,
        )

        assert report.results == ()


class TestPreparedSets:
    def test_a_set_prepares_though_its_checks_are_silenced_and_they_never_run(
        self, deploy_report: DeployReportFactory, check_calls: CheckCalls
    ) -> None:
        orders = CheckSet(prepare=check_calls.preparer("prepare"))
        orders.register_run_check(_ORDERS_CHECK)(check_calls.check("check"))
        entry = LoadedEntryPoint("orders", DEPLOY_CHECKS_GROUP, orders)

        deploy_report(
            _config(orders={}, checks={"silenced": [_ORDERS_CHECK]}),
            installed=make(InstalledEntryPoints, entries=[entry]),
        )

        assert check_calls.calls == ["prepare"]

    def test_what_the_scope_holds_for_a_set_is_not_read_again_and_its_neighbour_reads(
        self, deploy_report: DeployReportFactory, check_calls: CheckCalls
    ) -> None:
        held = CheckSet(prepare=check_calls.preparer("held"))
        read = CheckSet(prepare=check_calls.preparer("read"))
        held.register_run_check("orders.W001")(
            lambda run: Finding(message=repr(run.prepared_for(held)), hint="-")
        )
        read.register_run_check("orders.W002")(
            lambda run: Finding(message=repr(run.prepared_for(read)), hint="-")
        )
        installed = make(
            InstalledEntryPoints,
            entries=[
                LoadedEntryPoint("orders", DEPLOY_CHECKS_GROUP, held),
                LoadedEntryPoint("orders", DEPLOY_CHECKS_GROUP, read),
            ],
        )

        report = deploy_report(
            _config(orders={}),
            installed=installed,
            scope=make(CheckScope, prepared={held: ("from the process",)}),
        )

        assert ([r.message for r in report.results], check_calls.calls) == (
            ["('from the process',)", "('read',)"],
            ["read"],
        )

    def test_a_refused_preparation_is_raised_before_any_check_is_called(
        self, deploy_report: DeployReportFactory, check_calls: CheckCalls
    ) -> None:
        orders = CheckSet(prepare=check_calls.preparer("prepare", refusal=_ORDERS_UNREADABLE))
        orders.register_run_check(_ORDERS_CHECK)(check_calls.check("orders"))
        application = CheckSet()
        application.register_run_check("acme.W001")(check_calls.check("application"))
        entry = LoadedEntryPoint("orders", DEPLOY_CHECKS_GROUP, orders)

        config = _config(orders={})
        installed = make(InstalledEntryPoints, entries=[entry])

        with pytest.raises(ConfigError, match=str(_ORDERS_UNREADABLE)):
            deploy_report(config, installed=installed, application=application)

        assert check_calls.calls == ["prepare"]

    def test_a_run_without_a_scan_refuses_to_say_what_was_discovered(self) -> None:
        run = make(CheckRun, config=_config(), installed=ONLY_BILLING, scan=None)

        with pytest.raises(InvalidUse, match="scans no package"):
            _ = run.discovered

    @pytest.mark.parametrize(
        "held",
        [{"prepared": {CheckSet(): ("read",)}}, {"scan": _UnhashableScan()}],
        ids=["prepared", "unhashable-scan"],
    )
    def test_a_run_is_hashable_whatever_was_prepared(self, held: dict[str, Any]) -> None:
        run = make(CheckRun, config=_config(), installed=ONLY_BILLING)

        assert (replace(run, **held), hash(replace(run, **held))) == (run, hash(run))

    def test_a_set_used_under_two_paths_prepares_once(
        self, deploy_report: DeployReportFactory, check_calls: CheckCalls
    ) -> None:
        orders = CheckSet(prepare=check_calls.preparer("prepare"))
        installed = make(
            InstalledEntryPoints,
            entries=[
                LoadedEntryPoint("orders", DEPLOY_CHECKS_GROUP, orders),
                LoadedEntryPoint("shipping", DEPLOY_CHECKS_GROUP, orders),
            ],
        )

        deploy_report(_config(orders={}, shipping={}), installed=installed)

        assert check_calls.calls == ["prepare"]


class TestUnknownPaths:
    def test_only_a_path_neither_installed_nor_declared_is_unknown_in_input_order(self) -> None:
        run = make(CheckRun, config=_config(orders={"region": "eu"}), installed=ONLY_BILLING)

        unknown = run.unknown_paths(["zeta.nothing", "orders.region", "billing", "alpha.nothing"])

        assert unknown == ("zeta.nothing", "alpha.nothing")


class TestApplicationCheckModules:
    def test_a_listed_module_is_imported_and_its_checks_run(
        self, deploy_report: DeployReportFactory, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        check = write_failing_check_module(tmp_path)
        monkeypatch.syspath_prepend(str(check.directory))
        area, key = check.trigger.split(".")
        config = _config(checks=check.checks_section(), **{area: {key: True}})

        report = deploy_report(config)

        assert [r.id for r in report.results if r.id.startswith(area)] == [check.check_id]

    def test_a_module_failing_at_import_is_a_config_error(
        self, deploy_report: DeployReportFactory, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        (tmp_path / "broken_checks_module.py").write_text("raise RuntimeError('boom')\n")
        monkeypatch.syspath_prepend(str(tmp_path))
        config = _config(checks={"modules": ["broken_checks_module"]})

        with pytest.raises(ConfigError, match="broken_checks_module"):
            deploy_report(config, installed=make(InstalledEntryPoints, entries=[]))

    def test_a_module_that_cannot_be_imported_is_a_config_error(
        self, deploy_report: DeployReportFactory
    ) -> None:
        config = _config(checks={"modules": ["no_such_package.checks"]})

        with pytest.raises(ConfigError, match="no_such_package.checks"):
            deploy_report(config, installed=make(InstalledEntryPoints, entries=[]))

    def test_an_unknown_key_under_checks_is_a_config_error(
        self, deploy_report: DeployReportFactory
    ) -> None:
        config = _config(checks={"silence": [_ERROR_ID]})

        with pytest.raises(ConfigError, match="silence"):
            deploy_report(config, installed=make(InstalledEntryPoints, entries=[]))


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
        self, deploy_report: DeployReportFactory, checks: dict[str, Any]
    ) -> None:
        config = _config(checks=checks, shared={"silenced": [_ERROR_ID]})

        with pytest.raises(ConfigError, match="the checks section holds a placeholder"):
            deploy_report(config, installed=make(InstalledEntryPoints, entries=[]))
