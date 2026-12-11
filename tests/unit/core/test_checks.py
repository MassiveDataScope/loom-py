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
    CheckScope,
    CheckSet,
    ChecksEvent,
    CompositionCheck,
    DeployCheckError,
    Finding,
    InstalledChecks,
    SkippedCheck,
    SkipReason,
    enforce_deploy_checks,
    run_deploy_checks,
)
from loom.core.config import ConfigContext
from loom.core.config.errors import ConfigError
from loom.core.environment import Environment
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.testing import make
from tests.helpers.deploy_checks import (
    BILLING,
    BILLING_CHECK,
    BILLING_WITHOUT_ITS_GATEWAY,
    ONLY_BILLING,
    REST_WITHOUT_ITS_MODULE,
    SHIPPING,
    UNLOADABLE_BILLING,
    write_failing_check_module,
)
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
        finding = Finding(message="sandbox gateway", hint="use the live one")
        registry.register("billing.invoices.W001")(lambda config: finding)

        report = run_deploy_checks(_config(), application=registry)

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

        report = run_deploy_checks(
            _config(billing={"gateway": "sandbox"}), installed=ONLY_BILLING, application=CheckSet()
        )

        assert [r.id for r in report.results] == ["billing.gateway.E001"]
        assert report.checked == ("billing",)
        assert report.skipped == ()

    def test_an_undeclared_path_is_skipped_and_its_entry_is_never_loaded(self) -> None:
        report = run_deploy_checks(_config(), installed=UNLOADABLE_BILLING, application=CheckSet())

        assert [s.describe() for s in report.skipped] == ["billing (not declared)"]
        assert report.checked == ()

    def test_a_declared_path_the_process_excludes_is_left_out_by_the_process(self) -> None:
        scope = CheckScope(excluded=frozenset({"billing"}))

        report = run_deploy_checks(
            _config(billing={}), installed=ONLY_BILLING, scope=scope, application=CheckSet()
        )

        assert [s.describe() for s in report.skipped] == ["billing (left out by the process)"]

    def test_a_used_path_missing_a_third_party_module_fails_whatever_is_silenced(self) -> None:
        config = _config(billing={}, checks={"silenced": ["billing.gateway.E001"]})

        with pytest.raises(ConfigError, match="billing"):
            run_deploy_checks(config, installed=UNLOADABLE_BILLING, application=CheckSet())

    def test_the_same_id_in_two_sets_is_refused(self) -> None:
        both = InstalledEntryPoints([BILLING, SHIPPING])

        with pytest.raises(ValueError, match="registered by two check sets"):
            run_deploy_checks(
                _config(billing={}, shipping={}), installed=both, application=CheckSet()
            )

    def test_each_run_scopes_its_own_configuration(self) -> None:

        first = run_deploy_checks(
            _config(billing={}), installed=ONLY_BILLING, application=CheckSet()
        )
        second = run_deploy_checks(_config(), installed=ONLY_BILLING, application=CheckSet())

        assert [r.id for r in first.results] == ["billing.gateway.E001"]
        assert second.results == ()

    @pytest.mark.parametrize("environment", [Environment.DEVELOPMENT, Environment.TEST])
    def test_a_local_environment_loads_no_check_set(self, environment: Environment) -> None:
        report = enforce_deploy_checks(
            _config(billing={}), environment, installed=UNLOADABLE_BILLING, application=CheckSet()
        )

        assert report is None


class TestRunDeployChecks:
    def test_the_level_comes_from_the_id(self) -> None:
        report = run_deploy_checks(_config(), application=_registry())

        assert {(r.id, r.level) for r in report.results} == {
            (_ERROR_ID, CheckLevel.ERROR),
            (_WARNING_ID, CheckLevel.WARNING),
        }

    def test_a_check_that_finds_nothing_reports_nothing(self) -> None:
        report = run_deploy_checks(_config(sample={"safe": True}), application=_registry())

        assert [r.id for r in report.results] == [_WARNING_ID]

    def test_a_silenced_id_does_not_run_and_is_reported_as_silenced(self) -> None:
        config = _config(checks={"silenced": [_ERROR_ID]})

        report = run_deploy_checks(config, application=_registry())

        assert [r.id for r in report.results] == [_WARNING_ID]
        assert report.silenced == (_ERROR_ID,)

    def test_a_silenced_entry_outside_the_id_scheme_is_a_config_error(self) -> None:
        config = _config(checks={"silenced": ["E001"]})

        registry = _registry()

        with pytest.raises(ConfigError, match="'E001'"):
            run_deploy_checks(config, application=registry)


class TestEnforceDeployChecks:
    @pytest.mark.parametrize("environment", [Environment.DEVELOPMENT, Environment.TEST])
    def test_local_environments_run_no_check_and_say_so_once(
        self,
        environment: Environment,
        installed: InstalledEntryPoints,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        with caplog.at_level(logging.WARNING, logger=_LOGGER):
            report = enforce_deploy_checks(
                _config(), environment, installed=installed, application=_registry()
            )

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
            enforce_deploy_checks(config, environment, installed=installed, application=registry)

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
            report = enforce_deploy_checks(
                _config(sample={"safe": True}),
                Environment.PRODUCTION,
                installed=installed,
                application=_registry(),
            )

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
            enforce_deploy_checks(
                config, Environment.STAGING, installed=installed, application=_registry()
            )

        log = CapturedLog(caplog)
        assert log.levels(ChecksEvent.DEPLOY_SILENCED) == [logging.WARNING]
        assert _ERROR_ID in log.rendered(ChecksEvent.DEPLOY_SILENCED)[0]


_WIRING_PATH = "acme.wiring"
_WIRED = {"wiring": {}}
_WIRING_WARNING_ID = "acme.wiring.W001"
_LOOSE_WIRING = make(Finding, message="the wiring is loose", hint="tighten it")
_WIRING_WARNING = make(
    CompositionCheck, check_id=_WIRING_WARNING_ID, path=_WIRING_PATH, find=lambda: _LOOSE_WIRING
)
_WIRING_ERROR = make(
    CompositionCheck, check_id="acme.wiring.E001", path=_WIRING_PATH, find=lambda: _LOOSE_WIRING
)
_NEVER_RUN = make(
    CompositionCheck, check_id=_WIRING_WARNING_ID, path=_WIRING_PATH, find=lambda: 1 / 0
)
_BILLING_EXTRAS = _registry(error=False)


class TestCompositionCheck:
    @pytest.mark.parametrize(
        ("installed", "composition", "check_ids"),
        [
            (
                ONLY_BILLING,
                (
                    make(
                        CompositionCheck,
                        check_id=_WIRING_WARNING_ID,
                        path="billing",
                        find=lambda: _LOOSE_WIRING,
                    ),
                ),
                (BILLING_CHECK, _WIRING_WARNING_ID),
            ),
            (
                make(
                    InstalledEntryPoints,
                    entries=[
                        BILLING,
                        EntryPoint("billing", f"{__name__}:_BILLING_EXTRAS", DEPLOY_CHECKS_GROUP),
                    ],
                ),
                (),
                (BILLING_CHECK, _WARNING_ID),
            ),
        ],
        ids=["installed-and-composition", "two-installed"],
    )
    @pytest.mark.parametrize(
        ("scope", "expected"),
        [
            (make(CheckScope), (("billing",), ())),
            (
                make(CheckScope, excluded=frozenset({"billing"})),
                ((), (make(SkippedCheck, path="billing", reason=SkipReason.EXCLUDED),)),
            ),
        ],
        ids=["checked", "skipped"],
    )
    def test_a_shared_path_is_listed_once(
        self,
        installed: InstalledEntryPoints,
        composition: tuple[CompositionCheck, ...],
        check_ids: tuple[str, ...],
        scope: CheckScope,
        expected: tuple[tuple[str, ...], tuple[SkippedCheck, ...]],
    ) -> None:
        report = run_deploy_checks(
            _config(billing={}),
            installed=installed,
            scope=scope,
            application=CheckSet(),
            composition=composition,
        )

        assert (report.checked, report.skipped, tuple(result.id for result in report.results)) == (
            *expected,
            check_ids if expected[0] else (),
        )

    @pytest.mark.parametrize(
        ("check", "level"),
        [(_WIRING_WARNING, CheckLevel.WARNING), (_WIRING_ERROR, CheckLevel.ERROR)],
        ids=["warning", "error"],
    )
    def test_its_finding_is_reported_among_the_check_sets_at_the_level_of_its_id(
        self, check: CompositionCheck, level: CheckLevel
    ) -> None:
        report = run_deploy_checks(
            _config(acme=_WIRED),
            installed=InstalledEntryPoints([]),
            application=_registry(warning=False),
            composition=[check],
        )

        assert [(r.id, r.level, r.describe()) for r in report.results] == [
            (check.check_id, level, f"{check.check_id}: the wiring is loose Hint: tighten it"),
            (_ERROR_ID, CheckLevel.ERROR, f"{_ERROR_ID}: sample is unsafe Hint: set sample.safe"),
        ]

    def test_its_path_is_listed_as_checked_among_the_paths_of_the_check_sets(self) -> None:
        report = run_deploy_checks(
            _config(billing={}, acme=_WIRED),
            installed=ONLY_BILLING,
            application=CheckSet(),
            composition=[_WIRING_WARNING],
        )

        assert report.checked == ("acme.wiring", "billing")

    def test_a_path_the_process_leaves_out_is_listed_as_skipped_and_its_check_never_runs(
        self,
    ) -> None:
        report = run_deploy_checks(
            _config(acme=_WIRED),
            installed=InstalledEntryPoints([]),
            scope=CheckScope(excluded=frozenset({_WIRING_PATH})),
            application=CheckSet(),
            composition=[_NEVER_RUN],
        )

        assert (report.skipped, report.results) == (
            (SkippedCheck("acme.wiring", SkipReason.EXCLUDED),),
            (),
        )

    def test_a_silenced_id_does_not_run(self) -> None:
        report = run_deploy_checks(
            _config(acme=_WIRED, checks={"silenced": [_WIRING_WARNING_ID]}),
            installed=InstalledEntryPoints([]),
            application=CheckSet(),
            composition=[_NEVER_RUN],
        )

        assert report.results == ()

    def test_a_check_that_finds_nothing_reports_nothing(self) -> None:
        finds_nothing = make(
            CompositionCheck, check_id=_WIRING_WARNING_ID, path=_WIRING_PATH, find=lambda: None
        )

        report = run_deploy_checks(
            _config(acme=_WIRED),
            installed=InstalledEntryPoints([]),
            application=CheckSet(),
            composition=[finds_nothing],
        )

        assert report.results == ()

    def test_an_id_outside_the_scheme_is_refused(self) -> None:
        with pytest.raises(ValueError, match="check id"):
            CompositionCheck(check_id="wiring", path=_WIRING_PATH, find=lambda: _LOOSE_WIRING)

    def test_an_id_a_check_set_also_registers_is_refused(self) -> None:
        billing_again = make(
            CompositionCheck, check_id=BILLING_CHECK, path=_WIRING_PATH, find=lambda: None
        )

        with pytest.raises(ValueError, match="registered by two check sets"):
            run_deploy_checks(
                _config(billing={}, acme=_WIRED),
                installed=ONLY_BILLING,
                composition=[billing_again],
            )

    @pytest.mark.parametrize("environment", [Environment.DEVELOPMENT, Environment.TEST])
    def test_a_local_environment_runs_no_composition_check(self, environment: Environment) -> None:
        report = enforce_deploy_checks(
            _config(acme=_WIRED),
            environment,
            installed=InstalledEntryPoints([]),
            application=CheckSet(),
            composition=[_NEVER_RUN],
        )

        assert report is None

    def test_startup_logs_a_composition_warning_before_it_fails_on_the_error_of_a_check(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        with pytest.raises(DeployCheckError):
            enforce_deploy_checks(
                _config(acme=_WIRED),
                Environment.PRODUCTION,
                installed=InstalledEntryPoints([]),
                application=_registry(warning=False),
                composition=[_WIRING_WARNING],
            )

        assert CapturedLog(caplog, _LOGGER).events == [
            (
                "loom.checks.deploy_warned",
                {
                    "loom.checks.id": _WIRING_WARNING_ID,
                    "loom.checks.message": _LOOSE_WIRING.message,
                },
            )
        ]

    def test_a_composition_error_fails_startup(self) -> None:
        with pytest.raises(DeployCheckError) as caught:
            enforce_deploy_checks(
                _config(acme=_WIRED),
                Environment.PRODUCTION,
                installed=InstalledEntryPoints([]),
                application=CheckSet(),
                composition=[_WIRING_ERROR],
            )

        assert [result.id for result in caught.value.results] == ["acme.wiring.E001"]


class TestApplicationCheckModules:
    def test_a_listed_module_is_imported_and_its_checks_run(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        check = write_failing_check_module(tmp_path)
        monkeypatch.syspath_prepend(str(check.directory))
        area, key = check.trigger.split(".")
        config = _config(checks=check.checks_section(), **{area: {key: True}})

        report = run_deploy_checks(config)

        assert [r.id for r in report.results if r.id.startswith(area)] == [check.check_id]

    def test_a_module_failing_at_import_is_a_config_error(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        (tmp_path / "broken_checks_module.py").write_text("raise RuntimeError('boom')\n")
        monkeypatch.syspath_prepend(str(tmp_path))
        config = _config(checks={"modules": ["broken_checks_module"]})

        registry = _registry()

        with pytest.raises(ConfigError, match="broken_checks_module"):
            run_deploy_checks(config, application=registry)

    def test_a_module_that_cannot_be_imported_is_a_config_error(self) -> None:
        config = _config(checks={"modules": ["no_such_package.checks"]})

        registry = _registry()

        with pytest.raises(ConfigError, match="no_such_package.checks"):
            run_deploy_checks(config, application=registry)

    def test_an_unknown_key_under_checks_is_a_config_error(self) -> None:
        config = _config(checks={"silence": [_ERROR_ID]})

        registry = _registry()

        with pytest.raises(ConfigError, match="silence"):
            run_deploy_checks(config, application=registry)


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

        registry = _registry()

        with pytest.raises(ConfigError, match="the checks section holds a placeholder"):
            run_deploy_checks(config, application=registry)
