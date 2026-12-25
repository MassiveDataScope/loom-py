"""``Project.as_written(...).check(...)``: the deploy checks on a configuration as written."""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path

import pytest

from loom.composition.project import Project
from loom.core.config import ConfigError
from loom.core.plugins.entrypoints import InstalledEntryPoints
from tests.helpers.composition import NO_DOCS, SQLITE_STORE, WriteConfig
from tests.helpers.deploy_checks import ONLY_BILLING
from tests.helpers.package_writer import PackageWriter

_UNAUTHENTICATED = {"app": {"name": "acme", "rest": NO_DOCS}}
_UNSCANNABLE = {"name": "acme", "packages": ["acme_unscannable_pkg"], "rest": NO_DOCS}


class TestProjectCheck:
    def test_reports_the_errors_of_a_bad_configuration(self, write_config: WriteConfig) -> None:
        config = write_config(_UNAUTHENTICATED)

        report = Project.as_written(config, environment="test").check()

        assert report.errors
        assert "app.rest" in report.checked

    def test_runs_the_check_sets_it_is_given(self, write_config: WriteConfig) -> None:
        config = write_config({"app": {"name": "acme"}, "billing": {}})

        report = Project.as_written(config, environment="test", installed=ONLY_BILLING).check()

        assert report.checked == ("billing",)

    def test_leaves_out_the_excluded_path(self, write_config: WriteConfig) -> None:
        config = write_config(_UNAUTHENTICATED)

        report = Project.as_written(config, environment="test").check(excluded=("app.rest",))

        assert not report.errors
        assert "app.rest (left out by the process)" in [
            skipped.describe() for skipped in report.skipped
        ]

    def test_skips_a_path_the_configuration_does_not_declare(
        self, write_config: WriteConfig
    ) -> None:
        config = write_config({"app": {"name": "acme"}})

        report = Project.as_written(config, environment="test").check()

        assert "app.rest (not declared)" in [s.describe() for s in report.skipped]
        assert "app.rest" not in report.checked

    def test_a_fastapi_entry_requires_app_rest_though_it_is_not_declared(
        self, write_config: WriteConfig
    ) -> None:
        config = write_config({"app": {"name": "acme", "entry": "fastapi"}})

        report = Project.as_written(config, environment="test").check()

        assert "loom.rest.E001" in [result.id for result in report.errors]

    def test_compiles_the_discovered_etl_pipelines(
        self, write_config: WriteConfig, write_package: PackageWriter
    ) -> None:
        write_package(
            "acme_untyped_etl",
            {
                "daily.py": "from loom.etl.pipeline import ETLPipeline\n"
                "class Daily(ETLPipeline): pass\n"
            },
        )
        config = write_config({"app": {"name": "acme", "packages": ["acme_untyped_etl"]}})

        report = Project.as_written(config, environment="test").check()

        assert [result.id for result in report.errors] == ["loom.etl.E001"]


class TestProjectAsWritten:
    def test_loads_without_resolving_a_placeholder(
        self, write_config: WriteConfig, tmp_path: Path
    ) -> None:
        config = write_config(
            {"secrets": {"name": {"ssm": "/acme/name"}}, "app": {"name": "${secrets:name}"}}
        )

        project = Project.as_written(config, environment="test")
        project.check(excluded=("app.rest",))

        assert project.config_root == tmp_path.resolve()

    def test_refuses_a_code_path_that_is_not_literal(self, write_config: WriteConfig) -> None:
        config = write_config({"app": {"name": "acme", "code_path": "${oc.env:CODE_DIR}"}})

        with pytest.raises(ConfigError, match=r"app\.code_path"):
            Project.as_written(config, environment="test")


class TestProjectForStartup:
    def test_keeps_the_entry_points_and_the_configuration_it_was_given(
        self, write_config: WriteConfig
    ) -> None:
        config = write_config({"app": {"name": "acme"}})
        written = Project.as_written(config, environment="test", installed=ONLY_BILLING)

        startup = written.for_startup()

        assert written.installed is ONLY_BILLING
        assert startup.installed is ONLY_BILLING
        assert startup.config is written.config

    def test_keeps_an_explicit_code_path_over_the_one_the_configuration_names(
        self, write_config: WriteConfig, tmp_path: Path
    ) -> None:
        config = write_config({"app": {"name": "acme", "code_path": "named"}})
        project = Project.load(config, environment="test", code_path=str(tmp_path / "explicit"))

        startup = project.for_startup()

        assert startup.code_path == project.code_path == tmp_path.resolve() / "explicit"


class TestCheckPrecedence:
    @pytest.mark.parametrize(
        ("sections", "match"),
        [
            pytest.param(
                {"checks": {"silence": []}},
                "the checks section is invalid",
                id="checks-section",
            ),
            pytest.param(
                {},
                "Cannot import discovered module 'acme_unscannable_pkg'",
                id="finding-then-scan",
            ),
        ],
    )
    def test_the_first_refused_section_is_reported(
        self,
        write_config: WriteConfig,
        installed: InstalledEntryPoints,
        sections: Mapping[str, object],
        match: str,
    ) -> None:
        config = write_config({"app": _UNSCANNABLE, **sections})
        project = Project.as_written(config, environment="test", installed=installed)

        with pytest.raises(ConfigError, match=match):
            project.check()

    @pytest.mark.parametrize(
        ("sections", "match"),
        [
            pytest.param(
                {"app": {**_UNSCANNABLE, "version": 5}, "checks": {"silence": []}},
                r"failed validation as 'AppConfig'.*\$\.version",
                id="app-section-before-checks-section",
            ),
            pytest.param(
                {"app": {**_UNSCANNABLE, "version": 5}, "stores": 5},
                "stores must map each store name to its section",
                id="stores-section-before-app-section",
            ),
        ],
    )
    def test_as_written_reports_the_section_refused_before_check(
        self,
        write_config: WriteConfig,
        installed: InstalledEntryPoints,
        sections: Mapping[str, object],
        match: str,
    ) -> None:
        config = write_config({"app": _UNSCANNABLE, **sections})

        with pytest.raises(ConfigError, match=match):
            Project.as_written(config, environment="test", installed=installed)

    def test_a_store_plugin_without_its_driver_is_reported_before_the_app_section(
        self, write_config: WriteConfig, without_drivers: InstalledEntryPoints
    ) -> None:
        config = write_config(
            {"app": {**_UNSCANNABLE, "version": 5}, "stores": {"default": SQLITE_STORE}}
        )

        with pytest.raises(ConfigError, match="store plugin 'sqlalchemy' needs"):
            Project.as_written(config, environment="test", installed=without_drivers)
