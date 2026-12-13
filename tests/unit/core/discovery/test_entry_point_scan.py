"""``app.entry_points``: the modules of installed entry points are scanned like ``app.packages``."""

from __future__ import annotations

import dataclasses
import logging
from importlib.metadata import EntryPoint

import pytest
from typer.testing import CliRunner

from loom.cli.app import app
from loom.composition.checked import CheckedProject
from loom.composition.project import Project
from loom.core.checks import DEPLOY_CHECKS_GROUP
from loom.core.config import ConfigContext, ConfigError
from loom.core.config.entry_points import EntryPointGroup
from loom.core.environment import Environment
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.core.stores.catalog import PLUGIN_ENTRY_POINT_GROUP
from tests.helpers.composition import Serving, composition_project
from tests.helpers.deploy_checks import (
    APP_WITH_AN_UNKNOWN_GROUP,
    BILLING,
    DISCOVERY,
    UNKNOWN_GROUP_MESSAGE,
    UNKNOWN_GROUP_WARNING,
)
from tests.helpers.loggers import CapturedLog
from tests.helpers.package_writer import GroupsConfigWriter, PackageWriter, ScannerFactory

_GROUP = "acme.plugins"
_CHECK = "loom.discovery.W001"
_HINT = (
    "install the distribution that provides it, fix the group name, or silence "
    "the check when the group is optional."
)
_PLUGIN_A = EntryPoint("acme_plugin_a", "acme_plugin_a", _GROUP)
_PLUGIN_B = EntryPoint("acme_plugin_b", "acme_plugin_b", _GROUP)
_PLUGIN_C = EntryPoint("acme_plugin_c", "acme_plugin_c", _GROUP)
_PLUGIN_F = EntryPoint("acme_plugin_f", "acme_plugin_f", _GROUP)
_PLUGIN_G = EntryPoint("acme_plugin_g", "acme_plugin_g", _GROUP)
_PLUGIN_O = EntryPoint("acme_plugin_o", "acme_plugin_o", _GROUP)
_PLUGIN_X = EntryPoint("acme_plugin_x", "acme_plugin_x", "acme.second")
_PLUGIN_Y = EntryPoint("acme_plugin_y", "acme_plugin_y", "acme.first")
_MODEL = (
    "from loom.core.model import BaseModel\n"
    "class {name}(BaseModel):\n"
    "    __tablename__ = '{table}'\n"
    "    id: int\n"
)
_USE_CASE = (
    "from loom.core.use_case.use_case import UseCase\n"
    "class {name}(UseCase[object, str]):\n"
    "    async def execute(self) -> str:\n"
    "        return 'pong'\n"
)


class TestEntryPointScan:
    def test_finds_a_model_and_a_use_case_of_an_entry_point_module(
        self, write_package: PackageWriter, build_scanner: ScannerFactory
    ) -> None:
        write_package(
            "acme_plugin_a",
            {
                "models.py": _MODEL.format(name="Plugged", table="plugged"),
                "cases.py": _USE_CASE.format(name="PluggedPing"),
            },
        )

        result = build_scanner(groups=[EntryPointGroup(_GROUP)], entries=[_PLUGIN_A]).discover()

        assert [model.__name__ for model in result.models] == ["Plugged"]
        assert [use_case.__name__ for use_case in result.use_cases] == ["PluggedPing"]

    def test_a_module_in_packages_and_entry_points_is_scanned_once(
        self, write_package: PackageWriter, build_scanner: ScannerFactory
    ) -> None:
        write_package("acme_plugin_b", {"models.py": _MODEL.format(name="Shared", table="shared")})
        write_package("acme_plugin_c", {"models.py": _MODEL.format(name="Other", table="other")})

        result = build_scanner(
            "acme_plugin_b", groups=[EntryPointGroup(_GROUP)], entries=[_PLUGIN_B, _PLUGIN_C]
        ).discover()

        assert [model.__name__ for model in result.models] == ["Shared", "Other"]

    def test_the_order_does_not_depend_on_how_the_groups_are_declared(
        self, write_package: PackageWriter, build_scanner: ScannerFactory
    ) -> None:
        for name in ("acme_plugin_x", "acme_plugin_y"):
            write_package(name, {"models.py": _MODEL.format(name=name.title(), table=name)})
        first, second = EntryPointGroup("acme.first"), EntryPointGroup("acme.second")

        forward = build_scanner(groups=[first, second], entries=[_PLUGIN_Y, _PLUGIN_X]).discover()
        backward = build_scanner(groups=[second, first], entries=[_PLUGIN_Y, _PLUGIN_X]).discover()

        assert forward.models == backward.models
        assert [model.__module__ for model in forward.models] == [
            "acme_plugin_x.models",
            "acme_plugin_y.models",
        ]

    def test_a_group_without_an_installed_entry_point_scans_nothing(
        self, build_scanner: ScannerFactory
    ) -> None:
        result = build_scanner(groups=[EntryPointGroup("acme.unknown")]).discover()

        assert result.models == ()

    def test_a_group_without_an_installed_entry_point_is_listed_by_empty_groups(
        self, build_scanner: ScannerFactory
    ) -> None:
        scanner = build_scanner(
            groups=[
                EntryPointGroup("acme.unknown"),
                EntryPointGroup(_GROUP),
                EntryPointGroup("acme.other"),
            ],
            entries=[_PLUGIN_G],
        )

        assert scanner.empty_groups() == ["acme.unknown", "acme.other"]

    def test_an_optional_group_without_an_installed_entry_point_is_not_listed(
        self, build_scanner: ScannerFactory
    ) -> None:
        scanner = build_scanner(
            groups=[
                EntryPointGroup("acme.typo"),
                EntryPointGroup("acme.plugins_maybe", is_optional=True),
            ]
        )

        assert scanner.empty_groups() == ["acme.typo"]

    def test_an_optional_group_with_entry_points_still_loads_them(
        self, write_package: PackageWriter, build_scanner: ScannerFactory
    ) -> None:
        write_package("acme_plugin_o", {"models.py": _MODEL.format(name="Maybe", table="maybe")})

        result = build_scanner(
            groups=[EntryPointGroup(_GROUP, is_optional=True)], entries=[_PLUGIN_O]
        ).discover()

        assert [model.__name__ for model in result.models] == ["Maybe"]

    def test_a_group_the_environment_provides_is_empty_where_it_is_not_installed(
        self, build_scanner: ScannerFactory
    ) -> None:
        scanner = build_scanner(groups=[EntryPointGroup(PLUGIN_ENTRY_POINT_GROUP)])

        assert scanner.empty_groups() == ["loom.stores.plugins"]


class TestEntryPointGroupDeclaration:
    @pytest.mark.parametrize(
        ("declared", "expected"),
        [
            ("acme.plugins", EntryPointGroup("acme.plugins")),
            ({"group": "acme.plugins"}, EntryPointGroup("acme.plugins")),
            (
                {"group": "acme.plugins", "optional": True},
                EntryPointGroup("acme.plugins", is_optional=True),
            ),
        ],
        ids=["string", "mapping-required", "mapping-optional"],
    )
    def test_an_item_is_decoded_into_one_group(
        self, declared: object, expected: EntryPointGroup
    ) -> None:
        assert EntryPointGroup.from_declared(declared) == expected

    def test_an_unknown_key_is_refused(self) -> None:
        with pytest.raises(ValueError, match="unknown key"):
            EntryPointGroup.from_declared({"group": "acme.plugins", "optionl": True})

    def test_the_application_config_refuses_an_unknown_key(
        self, write_groups_config: GroupsConfigWriter
    ) -> None:
        config = write_groups_config([{"group": "acme.plugins", "optionl": True}])

        with pytest.raises(ConfigError, match="unknown key"):
            Project.load(config, environment="test")

    @pytest.mark.parametrize(
        ("declared", "expected"),
        [
            (
                ["acme.plugins", {"group": "acme.maybe", "optional": True}],
                [EntryPointGroup("acme.plugins"), EntryPointGroup("acme.maybe", is_optional=True)],
            ),
            (["${oc.env:ACME_GROUP}", "acme.plugins"], [EntryPointGroup("acme.plugins")]),
            ([{"group": "acme.plugins", "optionl": True}], []),
            ("acme.plugins", []),
        ],
        ids=["literal", "placeholder-dropped", "undecodable-dropped", "not-a-list"],
    )
    def test_the_literal_items_are_the_groups_written_out(
        self, declared: object, expected: list[EntryPointGroup]
    ) -> None:
        assert EntryPointGroup.from_literal_items(declared) == expected


_ACME_WITH_AN_UNKNOWN_GROUP = {"app": APP_WITH_AN_UNKNOWN_GROUP}


class TestEmptyGroupAtStartup:
    def test_startup_accepts_the_group_and_logs_nothing_of_its_own(
        self, unknown_group_config: str, caplog: pytest.LogCaptureFixture
    ) -> None:
        project = Project.load(unknown_group_config, environment="test")

        discovered = project.discovered

        assert (discovered.models, CapturedLog(caplog, "loom.core.discovery.scanner").events) == (
            (),
            [],
        )

    def test_a_deployed_environment_logs_the_warning_of_the_deploy_checks(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        project = composition_project(
            ConfigContext.from_dict(_ACME_WITH_AN_UNKNOWN_GROUP), environment=Environment.PRODUCTION
        )

        project.compose(Serving())

        assert CapturedLog(caplog, "loom.core.checks").entries == [UNKNOWN_GROUP_WARNING]

    def test_a_group_the_project_has_installed_gives_no_warning(
        self,
        write_package: PackageWriter,
        installed: InstalledEntryPoints,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        write_package("acme_plugin_f", {})
        raw = {"app": {"name": "acme", "entry_points": [_GROUP]}}
        project = dataclasses.replace(
            composition_project(ConfigContext.from_dict(raw), environment=Environment.PRODUCTION),
            installed=installed.with_entries(_PLUGIN_F),
        )

        project.compose(Serving())

        assert CapturedLog(caplog, "loom.core.checks").entries == []

    def test_a_silenced_warning_is_logged_as_silenced_only(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        raw = {**_ACME_WITH_AN_UNKNOWN_GROUP, "checks": {"silenced": [_CHECK]}}
        project = composition_project(
            ConfigContext.from_dict(raw), environment=Environment.PRODUCTION
        )

        project.compose(Serving())

        assert CapturedLog(caplog, "loom.core.checks").events == [
            (
                "loom.checks.deploy_silenced",
                {"deployment.environment.name": "production", "loom.checks.ids": [_CHECK]},
            )
        ]

    @pytest.mark.parametrize(
        "environment", [Environment.DEVELOPMENT, Environment.TEST], ids=["development", "test"]
    )
    def test_a_local_environment_logs_no_warning_of_the_group(
        self, caplog: pytest.LogCaptureFixture, environment: Environment
    ) -> None:
        project = composition_project(
            ConfigContext.from_dict(_ACME_WITH_AN_UNKNOWN_GROUP), environment=environment
        )

        project.compose(Serving())

        assert CapturedLog(caplog, "loom.core.checks").entries == [
            (
                "loom.checks.deploy_skipped",
                logging.WARNING,
                {"deployment.environment.name": str(environment)},
                "",
            )
        ]


class TestEmptyGroupInLoomCheck:
    def test_loom_check_warns_with_the_stable_id_naming_the_group(
        self, unknown_group_config: str
    ) -> None:
        checked = CheckedProject.load(unknown_group_config, environment="test")

        assert [result.describe() for result in checked.report.warnings] == [
            f"{_CHECK}: {UNKNOWN_GROUP_MESSAGE} Hint: {_HINT}"
        ]
        assert checked.report.errors == ()

    def test_the_warning_can_be_silenced_for_a_required_group(
        self, write_groups_config: GroupsConfigWriter
    ) -> None:
        config = write_groups_config(["acme.unknown"], silenced=[_CHECK])

        checked = CheckedProject.load(config, environment="test")

        assert checked.report.warnings == ()

    def test_a_placeholder_group_is_not_judged(
        self, write_groups_config: GroupsConfigWriter
    ) -> None:
        config = write_groups_config(["${oc.env:ACME_GROUP,acme.unknown}"])

        checked = CheckedProject.load(config, environment="test")

        assert checked.report.warnings == ()

    def test_an_installed_group_passes(
        self,
        write_groups_config: GroupsConfigWriter,
        write_package: PackageWriter,
        installed: InstalledEntryPoints,
    ) -> None:
        write_package("acme_plugin_f", {})
        config = write_groups_config([_GROUP])

        checked = CheckedProject.load(
            config, environment="test", installed=installed.with_entries(_PLUGIN_F)
        )

        assert checked.report.warnings == ()

    def test_the_module_of_an_installed_group_is_scanned_without_a_log_of_the_scanner(
        self,
        write_groups_config: GroupsConfigWriter,
        write_package: PackageWriter,
        installed: InstalledEntryPoints,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        write_package("acme_plugin_f", {"models.py": _MODEL.format(name="Found", table="found")})
        config = write_groups_config([_GROUP])
        checked = CheckedProject.load(
            config, environment="test", installed=installed.with_entries(_PLUGIN_F)
        )

        found = [model.__name__ for model in checked.discovered.models]

        assert (found, CapturedLog(caplog, "loom.core.discovery.scanner").events) == (["Found"], [])

    def test_the_warning_is_a_registered_check_set(self, installed: InstalledEntryPoints) -> None:
        assert "app.entry_points" in installed.names(DEPLOY_CHECKS_GROUP)

    def test_a_hand_built_installed_set_does_not_add_w001(self, unknown_group_config: str) -> None:
        checked = CheckedProject.load(unknown_group_config, installed=InstalledEntryPoints([]))

        assert checked.report.results == ()

    def test_replacing_the_app_entry_points_check_set_removes_w001(
        self, unknown_group_config: str, installed: InstalledEntryPoints
    ) -> None:
        replacement = EntryPoint("app.entry_points", BILLING.value, DEPLOY_CHECKS_GROUP)
        checked = CheckedProject.load(
            unknown_group_config, installed=installed.with_entries(replacement)
        )

        assert [result.id for result in checked.report.results] == ["billing.gateway.E001"]

    @pytest.mark.parametrize(
        ("order", "expected"),
        [
            ((0, 1), ["billing.gateway.E001", "loom.discovery.W001"]),
            ((1, 0), ["loom.discovery.W001", "billing.gateway.E001"]),
        ],
        ids=["extension-first", "discovery-first"],
    )
    def test_sets_of_the_same_path_run_in_installed_order(
        self, unknown_group_config: str, order: tuple[int, int], expected: list[str]
    ) -> None:
        extension = EntryPoint("app.entry_points", BILLING.value, DEPLOY_CHECKS_GROUP)
        entries = (extension, DISCOVERY)
        installed = InstalledEntryPoints(entries[index] for index in order)

        checked = CheckedProject.load(unknown_group_config, installed=installed)

        assert [result.id for result in checked.report.results] == expected

    def test_loom_check_prints_and_counts_the_warning(self, unknown_group_config: str) -> None:
        result = CliRunner().invoke(
            app, ["check", "--deploy", unknown_group_config, "--skip", "app.rest"]
        )

        assert (
            f"WARNING {_CHECK}: {UNKNOWN_GROUP_MESSAGE} Hint: {_HINT}\n0 error(s), 1 warning(s)\n"
        ) in result.output

    def test_skipping_the_path_of_the_groups_drops_the_warning(
        self, unknown_group_config: str
    ) -> None:
        skips = ["--skip", "app.rest", "--skip", "app.entry_points"]

        result = CliRunner().invoke(app, ["check", "--deploy", unknown_group_config, *skips])

        assert (
            "skipped: app.entry_points (left out by the process), "
            "app.rest (left out by the process), observability.log (not declared), "
            "stores (not declared), stores.settings.cursors (not declared)\n"
            "0 error(s), 0 warning(s)\n"
        ) in result.output

    def test_the_path_of_the_groups_is_listed_as_checked(self, unknown_group_config: str) -> None:
        checked = CheckedProject.load(unknown_group_config, environment="test")

        assert checked.report.checked == ("app.entry_points",)


_OPTIONAL_UNKNOWN = {"group": "acme.unknown", "optional": True}


class TestOptionalGroup:
    @pytest.mark.parametrize(
        ("entry_points", "messages"),
        [
            ([_OPTIONAL_UNKNOWN], []),
            (
                ["acme.typo", _OPTIONAL_UNKNOWN, {"group": "acme.other"}],
                ["app.entry_points group 'acme.typo', 'acme.other' has no installed entry point."],
            ),
        ],
        ids=["optional", "mixed"],
    )
    def test_only_a_required_empty_group_warns(
        self,
        write_groups_config: GroupsConfigWriter,
        entry_points: list[object],
        messages: list[str],
    ) -> None:
        checked = CheckedProject.load(write_groups_config(entry_points), environment="test")

        assert [warning.message for warning in checked.report.warnings] == messages

    def test_loom_check_does_not_warn_for_an_optional_group(
        self, write_groups_config: GroupsConfigWriter
    ) -> None:
        config = write_groups_config([_OPTIONAL_UNKNOWN])

        result = CliRunner().invoke(app, ["check", "--deploy", config, "--skip", "app.rest"])

        assert _CHECK not in result.output, result.output
