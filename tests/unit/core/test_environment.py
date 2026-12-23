"""One environment selector, resolved once at startup.

``LOOM_ENV`` or an explicit argument picks the environment; with neither the
environment is production, so a container started without the variable runs
with the secure defaults. An unknown value is a startup error, never a silent
fallback. The environment also picks the configuration overlay of a config
directory: ``base.yaml`` first, then ``<environment>.yaml`` when present.
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

from loom.core.config.errors import ConfigError
from loom.core.environment import Environment, process_variables
from loom.core.environment_variables import CONFIG_DIR_VARIABLE, ENVIRONMENT_VARIABLE


class TestResolveEnvironment:
    @pytest.mark.usefixtures("no_selector")
    def test_without_a_selector_the_environment_is_production(self) -> None:
        assert Environment.resolve() is Environment.PRODUCTION

    def test_the_variable_selects_the_environment(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv(ENVIRONMENT_VARIABLE, "development")

        assert Environment.resolve() is Environment.DEVELOPMENT

    def test_a_replaced_process_environment_is_read(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(os, "environ", {ENVIRONMENT_VARIABLE: "staging"})

        assert Environment.resolve() is Environment.STAGING

    def test_an_explicit_argument_overrides_the_variable(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv(ENVIRONMENT_VARIABLE, "development")

        assert Environment.resolve("staging") is Environment.STAGING

    def test_an_explicit_member_is_returned_as_is(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv(ENVIRONMENT_VARIABLE, "production")

        assert Environment.resolve(Environment.TEST) is Environment.TEST

    def test_an_unknown_variable_value_is_a_startup_error_naming_the_valid_ones(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv(ENVIRONMENT_VARIABLE, "live")

        with pytest.raises(ConfigError) as caught:
            Environment.resolve()

        message = str(caught.value)
        assert "'live'" in message
        assert ENVIRONMENT_VARIABLE in message
        assert "production, staging, development, local, test" in message
        assert "dev (development)" in message

    @pytest.mark.usefixtures("no_selector")
    def test_an_unknown_argument_is_a_startup_error(self) -> None:
        with pytest.raises(ConfigError, match="'live'"):
            Environment.resolve("live")

    def test_an_empty_variable_is_not_read_as_unset(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv(ENVIRONMENT_VARIABLE, "")

        with pytest.raises(ConfigError, match=ENVIRONMENT_VARIABLE):
            Environment.resolve()


class TestParseEnvironment:
    def test_a_value_from_another_source_parses_to_its_member(self) -> None:
        assert Environment.parse(" Staging ", source="environments key") is Environment.STAGING

    @pytest.mark.parametrize(
        ("abbreviation", "environment"),
        [
            ("prod", Environment.PRODUCTION),
            ("stg", Environment.STAGING),
            ("dev", Environment.DEVELOPMENT),
            (" Develop ", Environment.DEVELOPMENT),
        ],
        ids=["prod", "stg", "dev", "develop"],
    )
    def test_an_abbreviation_parses_to_its_member(
        self, abbreviation: str, environment: Environment
    ) -> None:
        assert Environment.parse(abbreviation, source="environments key") is environment

    def test_an_unknown_value_names_its_source(self) -> None:
        with pytest.raises(ConfigError, match="'live' from environments key"):
            Environment.parse("live", source="environments key")


class TestDeployedEnvironments:
    @pytest.mark.parametrize(
        ("environment", "deployed"),
        [
            (Environment.PRODUCTION, True),
            (Environment.STAGING, True),
            (Environment.DEVELOPMENT, True),
            (Environment.LOCAL, False),
            (Environment.TEST, False),
        ],
        ids=["production-True", "staging-True", "development-True", "local-False", "test-False"],
    )
    def test_only_local_and_test_are_not_deployed(
        self, environment: Environment, deployed: bool
    ) -> None:
        assert environment.is_deployed is deployed


class TestOverrideVariables:
    def test_only_the_loom_double_underscore_variables_are_overrides(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("LOOM__APP__NAME", "x")
        monkeypatch.setenv("LOOM_ENV", "test")
        monkeypatch.setenv("LOOMX__APP__NAME", "y")

        assert process_variables.override_variables() == {"LOOM__APP__NAME": "x"}


class TestEnvironmentImportsInAFreshInterpreter:
    @pytest.mark.parametrize(
        "module",
        ["loom.core.environment", "loom.core.config.overrides", "loom.core.checks"],
        ids=str,
    )
    def test_each_module_imports_first_in_a_fresh_interpreter(self, module: str) -> None:
        src = Path(__file__).resolve().parents[3] / "src"
        result = subprocess.run(
            [sys.executable, "-c", f"import {module}"],
            capture_output=True,
            text=True,
            check=False,
            env={"PYTHONPATH": str(src)},
        )

        assert result.returncode == 0, result.stderr


class TestConfirmEnvironment:
    """A declared environment confirms the process one; it never selects it."""

    def test_without_a_declaration_the_process_environment_holds(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv(ENVIRONMENT_VARIABLE, "staging")

        assert Environment.confirm(None, source="the run") is Environment.STAGING

    def test_a_matching_declaration_is_confirmed(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv(ENVIRONMENT_VARIABLE, "staging")

        assert Environment.confirm("Staging", source="the run") is Environment.STAGING

    def test_a_declaration_cannot_move_production_to_local(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv(ENVIRONMENT_VARIABLE, "production")

        with pytest.raises(ConfigError, match="'local'.*'production'"):
            Environment.confirm("local", source="the run")

    @pytest.mark.usefixtures("no_selector")
    def test_the_default_is_confirmed_like_the_variable(self) -> None:
        with pytest.raises(ConfigError, match="'staging'.*'production'"):
            Environment.confirm("staging", source="the run")


class TestConfigSourcePaths:
    def test_a_file_is_loaded_alone(self, tmp_path: Path) -> None:
        path = tmp_path / "etl.yaml"
        path.write_text("storage: {}\n")

        assert Environment.PRODUCTION.config_source_paths(str(path)) == (str(path),)

    def test_a_cloud_uri_is_loaded_alone(self) -> None:
        assert Environment.PRODUCTION.config_source_paths("s3://bucket/etl.yaml") == (
            "s3://bucket/etl.yaml",
        )

    def test_a_directory_layers_the_overlay_of_the_environment(self, tmp_path: Path) -> None:
        (tmp_path / "base.yaml").write_text("a: 1\n")
        (tmp_path / "staging.yaml").write_text("a: 2\n")

        assert Environment.STAGING.config_source_paths(str(tmp_path)) == (
            str(tmp_path / "base.yaml"),
            str(tmp_path / "staging.yaml"),
        )

    def test_an_environment_without_an_overlay_loads_the_base_alone(self, tmp_path: Path) -> None:
        (tmp_path / "base.yaml").write_text("app: {name: demo}\n")

        assert Environment.STAGING.config_source_paths(tmp_path) == (str(tmp_path / "base.yaml"),)

    def test_an_overlay_named_by_an_abbreviation_is_refused(self, tmp_path: Path) -> None:
        (tmp_path / "base.yaml").write_text("a: 1\n")
        (tmp_path / "dev.yaml").write_text("a: 2\n")

        with pytest.raises(ConfigError, match="dev.yaml.*development.yaml"):
            Environment.DEVELOPMENT.config_source_paths(tmp_path)

    def test_a_directory_without_a_base_is_a_config_error(self, tmp_path: Path) -> None:
        (tmp_path / "production.yaml").write_text("app: {name: live}\n")

        with pytest.raises(ConfigError, match="base.yaml"):
            Environment.PRODUCTION.config_source_paths(tmp_path)


class TestLoomVariable:
    def test_a_loom_variable_is_read(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv(CONFIG_DIR_VARIABLE, "/srv/config")

        assert process_variables.loom_variable(CONFIG_DIR_VARIABLE) == "/srv/config"

    def test_an_unset_variable_is_none(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.delenv(CONFIG_DIR_VARIABLE, raising=False)

        assert process_variables.loom_variable(CONFIG_DIR_VARIABLE) is None

    def test_only_loom_variables_are_read(self) -> None:
        with pytest.raises(ValueError, match="not a loom variable"):
            process_variables.loom_variable("HOME")


class TestScopedLoomVariable:
    def test_the_variable_is_set_inside_and_removed_after(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.delenv(CONFIG_DIR_VARIABLE, raising=False)

        with process_variables.scoped_loom_variable(CONFIG_DIR_VARIABLE, "/srv/inside"):
            inside = process_variables.loom_variable(CONFIG_DIR_VARIABLE)

        assert (inside, process_variables.loom_variable(CONFIG_DIR_VARIABLE)) == (
            "/srv/inside",
            None,
        )

    def test_a_previous_value_is_restored(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv(CONFIG_DIR_VARIABLE, "/srv/before")

        with process_variables.scoped_loom_variable(CONFIG_DIR_VARIABLE, "/srv/inside"):
            pass

        assert process_variables.loom_variable(CONFIG_DIR_VARIABLE) == "/srv/before"

    def test_only_loom_variables_are_set(self) -> None:
        scope = process_variables.scoped_loom_variable("HOME", "/tmp")

        with pytest.raises(ValueError, match="not a loom variable"):
            scope.__enter__()
