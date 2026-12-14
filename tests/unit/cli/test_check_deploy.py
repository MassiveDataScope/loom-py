"""``loom check --deploy``: the deploy checks for CI, without starting the app.

The command loads a config directory (``base.yaml`` plus the overlay of the
environment) or explicit files, runs every deploy check whatever the
environment, prints each finding with its id and hint, and exits non-zero when
an error remains.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest
import yaml
from typer.testing import CliRunner

from loom.cli.app import app
from tests.helpers.deploy_checks import write_failing_check_module

runner = CliRunner()
SRC = Path(__file__).resolve().parents[3] / "src"

_SAFE_APP: dict[str, Any] = {
    "name": "demo",
    "rest": {
        "docs_url": None,
        "redoc_url": None,
        "openapi_url": None,
        "auth": {
            "jwt": {
                "secret_path": "${secrets:/demo/jwt}",
                "audience": "demo-api",
                "issuer": "demo-idp",
            }
        },
    },
}
_UNAUTHENTICATED_APP: dict[str, Any] = {
    "name": "demo",
    "rest": {"docs_url": None, "redoc_url": None, "openapi_url": None},
}


def _write(path: Path, document: dict[str, Any]) -> Path:
    path.write_text(yaml.safe_dump(document), encoding="utf-8")
    return path


def _project(tmp_path: Path) -> Path:
    """A base without authentication that only the production overlay fixes."""
    _write(tmp_path / "base.yaml", {"app": _UNAUTHENTICATED_APP})
    _write(tmp_path / "production.yaml", {"app": _SAFE_APP})
    return tmp_path


def _run_cli(*args: str, blocked: tuple[str, ...] = ()) -> subprocess.CompletedProcess[str]:
    """Run ``loom`` in a clean interpreter, with *blocked* modules made unimportable."""
    script = (
        "import sys\n"
        f"for name in {blocked!r}:\n"
        "    sys.modules[name] = None\n"
        f"sys.argv = ['loom', *{args!r}]\n"
        "from loom.cli import main\n"
        "main()\n"
    )
    return subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        check=False,
        env={**os.environ, "PYTHONPATH": str(SRC)},
    )


class TestCheckDeploy:
    def test_a_clean_configuration_passes(self, tmp_path: Path) -> None:
        result = runner.invoke(
            app, ["check", "--deploy", "--env", "production", str(_project(tmp_path))]
        )

        assert result.exit_code == 0, result.output
        assert "loom.rest.E001" not in result.output

    def test_the_environment_picks_the_overlay_of_the_directory(self, tmp_path: Path) -> None:
        result = runner.invoke(
            app, ["check", "--deploy", "--env", "staging", str(_project(tmp_path))]
        )

        assert result.exit_code == 1
        assert "loom.rest.E001" in result.output

    def test_without_env_the_selector_variable_picks_the_overlay(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("LOOM_ENV", "production")

        result = runner.invoke(app, ["check", "--deploy", str(_project(tmp_path))])

        assert result.exit_code == 0, result.output

    def test_an_error_prints_its_id_and_hint_and_fails(self, tmp_path: Path) -> None:
        config = _write(tmp_path / "app.yaml", {"app": _UNAUTHENTICATED_APP})

        result = runner.invoke(app, ["check", "--deploy", str(config)])

        assert result.exit_code == 1
        assert "loom.rest.E001" in result.output
        assert "in each section named, configure 'jwt'" in result.output

    def test_warnings_alone_pass(self, tmp_path: Path) -> None:
        document = {"app": {**_SAFE_APP, "rest": {**_SAFE_APP["rest"], "docs_url": "/docs"}}}
        config = _write(tmp_path / "app.yaml", document)

        result = runner.invoke(app, ["check", "--deploy", str(config)])

        assert result.exit_code == 0, result.output
        assert "loom.rest.W001" in result.output

    def test_explicit_files_are_merged_left_to_right(self, tmp_path: Path) -> None:
        base = _write(tmp_path / "one.yaml", {"app": _UNAUTHENTICATED_APP})
        overlay = _write(tmp_path / "two.yaml", {"app": _SAFE_APP})

        result = runner.invoke(app, ["check", "--deploy", str(base), str(overlay)])

        assert result.exit_code == 0, result.output

    def test_a_directory_and_a_later_file_merge(self, tmp_path: Path) -> None:
        directory = tmp_path / "config"
        directory.mkdir()
        _write(directory / "base.yaml", {"app": _SAFE_APP})
        silenced = _write(tmp_path / "ci.yaml", {"checks": {"silenced": ["loom.rest.W001"]}})

        result = runner.invoke(app, ["check", "--deploy", str(directory), str(silenced)])

        assert result.exit_code == 0, result.output
        assert "checked: app.rest" in result.output
        assert "silenced: loom.rest.W001" in result.output

    def test_silenced_ids_are_listed(self, tmp_path: Path) -> None:
        document = {"app": _UNAUTHENTICATED_APP, "checks": {"silenced": ["loom.rest.E001"]}}
        config = _write(tmp_path / "app.yaml", document)

        result = runner.invoke(app, ["check", "--deploy", str(config)])

        assert result.exit_code == 0, result.output
        assert "silenced: loom.rest.E001" in result.output

    def test_an_unknown_environment_is_refused_at_parse_time(self, tmp_path: Path) -> None:
        result = runner.invoke(app, ["check", "--deploy", "--env", "prod", str(_project(tmp_path))])

        assert result.exit_code == 2
        assert "'prod' is not one of" in result.output

    def test_without_deploy_the_command_says_what_it_needs(self, tmp_path: Path) -> None:
        result = runner.invoke(app, ["check", str(_project(tmp_path))])

        assert result.exit_code == 2
        assert "--deploy" in result.output

    def test_a_fresh_process_loads_the_checks_of_every_installed_area(self, tmp_path: Path) -> None:
        config = _write(
            tmp_path / "app.yaml",
            {
                "app": _UNAUTHENTICATED_APP,
                "stores": {
                    "default": {"backend": "sqlalchemy", "url": "${oc.env:DATABASE_URL}"},
                    "settings": {"cursors": {"signing": "unsigned"}},
                },
            },
        )

        result = _run_cli("check", "--deploy", str(config))

        assert result.returncode == 1, result.stderr
        assert "loom.rest.E001" in result.stdout
        assert "loom.cursors.E001" in result.stdout

    def test_the_app_rest_checks_run_without_fastapi_installed(self, tmp_path: Path) -> None:
        config = _write(tmp_path / "app.yaml", {"app": _UNAUTHENTICATED_APP})

        result = _run_cli("check", "--deploy", str(config), blocked=("fastapi", "starlette"))

        assert result.returncode == 1, result.stderr
        assert "loom.rest.E001" in result.stdout
        assert "app.rest (" not in result.stdout.partition("skipped:")[2]

    def test_skipping_app_rest_runs_the_rest_of_the_checks_without_fastapi(
        self, tmp_path: Path
    ) -> None:
        observability = {"log": {"format": "xml"}}
        config = _write(
            tmp_path / "app.yaml", {"app": _UNAUTHENTICATED_APP, "observability": observability}
        )

        result = _run_cli(
            "check", "--deploy", "--skip", "app.rest", str(config), blocked=("fastapi",)
        )

        assert result.returncode == 1, result.stderr
        assert "loom.logger.E001" in result.stdout
        assert (
            "skipped: app.entry_points (not declared), app.rest (left out by the process)"
            in result.stdout
        )

    def test_an_undeclared_app_rest_is_skipped_and_never_imported(self, tmp_path: Path) -> None:
        config = _write(tmp_path / "worker.yaml", {"app": {"name": "acme"}})

        result = _run_cli("check", "--deploy", str(config), blocked=("fastapi",))

        assert result.returncode == 0, result.stderr
        assert "skipped: app.entry_points (not declared), app.rest (not declared)" in result.stdout

    def test_a_skip_path_that_matches_nothing_is_a_usage_error(self, tmp_path: Path) -> None:
        config = _write(tmp_path / "app.yaml", {"app": _SAFE_APP})

        result = runner.invoke(app, ["check", "--deploy", "--skip", "loom.rest", str(config)])

        assert result.exit_code == 2
        assert "loom.rest matches no check set" in result.output

    def test_an_invalid_checks_section_is_refused_before_an_unknown_skip_path(
        self, tmp_path: Path
    ) -> None:
        config = _write(tmp_path / "app.yaml", {"app": _SAFE_APP, "checks": {"silence": []}})

        result = runner.invoke(app, ["check", "--deploy", "--skip", "loom.rest", str(config)])

        assert (result.exit_code, result.stdout) == (1, "")
        assert "the checks section is invalid" in result.stderr

    def test_the_report_lists_the_paths_it_checked(self, tmp_path: Path) -> None:
        observability = {"log": {"format": "xml"}}
        config = _write(tmp_path / "app.yaml", {"app": _SAFE_APP, "observability": observability})

        result = runner.invoke(app, ["check", "--deploy", str(config)])

        assert "checked: app.rest, observability.log" in result.output
        assert (
            "skipped: app.entry_points (not declared), stores (not declared), "
            "stores.settings.cursors (not declared)"
        ) in result.output

    @pytest.mark.parametrize(
        "options", [(), ("--skip", "app.rest")], ids=["plain", "skipping-rest"]
    )
    def test_an_event_trigger_naming_no_job_fails_whatever_is_skipped(
        self, tmp_path: Path, options: tuple[str, ...]
    ) -> None:
        trigger = {"source": "eventbridge", "job": "Missing", "identity": {"subject": "svc:x"}}
        document = {"app": _SAFE_APP, "lambda": {"functions": {"events": {"trigger": trigger}}}}
        config = _write(tmp_path / "app.yaml", document)

        result = runner.invoke(app, ["check", "--deploy", *options, str(config)])

        assert result.exit_code == 1
        assert "'Missing', which is no discovered Job" in result.output

    def test_a_missing_server_package_does_not_hide_the_rest_checks(self, tmp_path: Path) -> None:
        config = _write(tmp_path / "app.yaml", {"app": _UNAUTHENTICATED_APP})

        result = _run_cli("check", "--deploy", str(config), blocked=("uvicorn", "httptools"))

        assert result.returncode == 1, result.stderr
        assert "loom.rest.E001" in result.stdout

    def test_the_application_check_modules_run_from_its_code_path(self, tmp_path: Path) -> None:
        check = write_failing_check_module(tmp_path / "src")
        area, key = check.trigger.split(".")
        document = {"app": _SAFE_APP, area: {key: True}, "checks": check.checks_section()}
        config = _write(tmp_path / "app.yaml", document)

        result = _run_cli("check", "--deploy", str(config))

        assert result.returncode == 1, result.stderr
        assert check.check_id in result.stdout

    def test_an_override_variable_is_checked_like_the_files(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        config = _write(tmp_path / "app.yaml", {"app": _SAFE_APP})
        monkeypatch.setenv("LOOM__OBSERVABILITY__LOG__LEVEL", "LOUD")

        result = runner.invoke(app, ["check", "--deploy", str(config)])

        assert result.exit_code == 1, result.output
        assert "loom.logger.E002" in result.output

    def test_skip_leaves_out_an_area_for_a_process_serving_no_http(self, tmp_path: Path) -> None:
        config = _write(
            tmp_path / "worker.yaml",
            {"app": {"name": "acme"}, "celery": {"broker_url": "memory://"}},
        )

        result = runner.invoke(app, ["check", "--deploy", "--skip", "app.rest", str(config)])

        assert result.exit_code == 0, result.output
        assert (
            "skipped: app.entry_points (not declared), app.rest (left out by the process)"
            in result.output
        )
        assert "loom.rest.E001" not in result.output

    def test_a_secret_placeholder_in_the_log_settings_does_not_break_the_check(
        self,
        tmp_path: Path,
    ) -> None:
        log_settings = {"format": "xml", "level": "${secrets:/logging/level}"}
        document = {"app": _SAFE_APP, "observability": {"log": log_settings}}
        config = _write(tmp_path / "app.yaml", document)

        result = runner.invoke(app, ["check", "--deploy", str(config)])

        assert result.exit_code == 1, result.output
        assert "loom.logger.E001" in result.output

    @pytest.mark.parametrize("code_path", ["${oc.env:CODE_DIR}", 5, ["src"]])
    def test_a_code_path_that_is_not_a_literal_path_fails(
        self, tmp_path: Path, code_path: object
    ) -> None:
        config = _write(tmp_path / "app.yaml", {"app": {**_SAFE_APP, "code_path": code_path}})

        result = runner.invoke(app, ["check", "--deploy", str(config)])

        assert result.exit_code == 1
        assert "app.code_path" in result.output


_REST_E001 = (
    "ERROR loom.rest.E001: the API authenticates no caller: neither jwt nor 'custom: true' "
    "is set in app.rest.auth. Hint: in each section named, configure 'jwt', or set "
    "'custom: true' and bind an Authenticator in an installer; list loom.rest.E001 under "
    "checks.silenced only when a gateway in front authenticates every request of every API "
    "named.\n"
)
_REST_W001 = (
    "WARNING loom.rest.W001: the API publishes its schema through app.rest.docs_url. "
    "Hint: set each of them to null in the deployed configuration.\n"
)
_TRIGGER_ERROR = "lambda.functions.events.trigger.job names 'Missing', which is no discovered Job"


def _findings_of_every_kind(tmp_path: Path) -> Path:
    """A configuration with an error, a warning, a silenced id, checked and skipped paths."""
    rest = {**_UNAUTHENTICATED_APP["rest"], "docs_url": "/docs"}
    document = {
        "app": {**_UNAUTHENTICATED_APP, "rest": rest},
        "observability": {"log": {"format": "json"}},
        "checks": {"silenced": ["loom.cursors.E001"]},
    }
    return _write(tmp_path / "app.yaml", document)


def _trigger_naming_no_job(tmp_path: Path) -> Path:
    """A clean configuration whose event trigger names no job: ``check_triggers`` refuses it."""
    trigger = {"source": "eventbridge", "job": "Missing", "identity": {"subject": "svc:x"}}
    document = {"app": _SAFE_APP, "lambda": {"functions": {"events": {"trigger": trigger}}}}
    return _write(tmp_path / "app.yaml", document)


def _invalid_checks_section(tmp_path: Path) -> Path:
    return _write(tmp_path / "app.yaml", {"app": _SAFE_APP, "checks": {"silence": []}})


def _check(config: Path, *options: str) -> Any:
    return runner.invoke(app, ["check", "--deploy", "--env", "production", *options, str(config)])


class TestCheckDeployText:
    def test_the_report_lists_every_kind_of_finding_in_order(self, tmp_path: Path) -> None:
        result = _check(_findings_of_every_kind(tmp_path))

        assert (result.exit_code, result.stderr) == (1, "")
        assert result.stdout == (
            "environment: production\n"
            "checked: app.rest, observability.log\n"
            "skipped: app.entry_points (not declared), stores (not declared), "
            "stores.settings.cursors (not declared)\n"
            "silenced: loom.cursors.E001\n" + _REST_E001 + _REST_W001 + "1 error(s), 1 warning(s)\n"
        )

    def test_a_refused_trigger_follows_the_printed_report_on_stderr(self, tmp_path: Path) -> None:
        result = _check(_trigger_naming_no_job(tmp_path))

        assert (result.exit_code, result.stderr) == (1, _TRIGGER_ERROR + "\n")
        assert result.stdout == (
            "environment: production\n"
            "checked: app.rest\n"
            "skipped: app.entry_points (not declared), observability.log (not declared), "
            "stores (not declared), stores.settings.cursors (not declared)\n"
            "0 error(s), 0 warning(s)\n"
        )

    def test_a_configuration_that_does_not_load_prints_only_its_error(self, tmp_path: Path) -> None:
        result = _check(_invalid_checks_section(tmp_path))

        assert (result.exit_code, result.stdout) == (1, "")
        assert result.stderr == (
            "the checks section is invalid: Object contains unknown field `silence`\n"
        )


_GOLDEN_REPORT = """\
{
  "format_version": 1,
  "environment": "production",
  "checked": [
    "app.rest",
    "observability.log"
  ],
  "skipped": [
    {
      "path": "app.entry_points",
      "reason": "not declared"
    },
    {
      "path": "stores",
      "reason": "not declared"
    },
    {
      "path": "stores.settings.cursors",
      "reason": "not declared"
    }
  ],
  "silenced": [
    "loom.cursors.E001"
  ],
  "results": [
    {
      "id": "loom.rest.E001",
      "level": "error",
      "message": "the API authenticates no caller: neither jwt nor 'custom: true' is set in app.rest.auth.",
      "hint": "in each section named, configure 'jwt', or set 'custom: true' and bind an Authenticator in an installer; list loom.rest.E001 under checks.silenced only when a gateway in front authenticates every request of every API named."
    },
    {
      "id": "loom.rest.W001",
      "level": "warning",
      "message": "the API publishes its schema through app.rest.docs_url.",
      "hint": "set each of them to null in the deployed configuration."
    }
  ],
  "errors": 1,
  "warnings": 1,
  "config_error": null
}
"""  # noqa: E501


class TestCheckDeployJson:
    def test_the_report_is_one_json_document_on_stdout(self, tmp_path: Path) -> None:
        result = _check(_findings_of_every_kind(tmp_path), "--format", "json")

        assert (result.exit_code, result.stderr) == (1, "")
        assert result.stdout == _GOLDEN_REPORT

    def test_a_report_without_errors_exits_zero(self, tmp_path: Path) -> None:
        result = _check(_project(tmp_path), "--format", "json")

        assert result.exit_code == 0, result.output
        assert json.loads(result.stdout)["errors"] == 0

    def test_a_refused_trigger_keeps_the_results_and_names_the_error(self, tmp_path: Path) -> None:
        result = _check(_trigger_naming_no_job(tmp_path), "--format", "json")

        document = json.loads(result.stdout)
        assert (result.exit_code, result.stderr) == (1, "")
        assert (document["environment"], document["checked"]) == ("production", ["app.rest"])
        assert document["config_error"] == _TRIGGER_ERROR

    def test_a_refused_trigger_keeps_the_findings_next_to_the_error(self, tmp_path: Path) -> None:
        trigger = {"source": "eventbridge", "job": "Missing", "identity": {"subject": "svc:x"}}
        config = _findings_of_every_kind(tmp_path)
        document = {
            **yaml.safe_load(config.read_text(encoding="utf-8")),
            "lambda": {"functions": {"events": {"trigger": trigger}}},
        }

        result = _check(_write(config, document), "--format", "json")

        report = json.loads(result.stdout)
        assert result.exit_code == 1
        assert [finding["id"] for finding in report["results"]] == [
            "loom.rest.E001",
            "loom.rest.W001",
        ]
        assert (report["errors"], report["warnings"]) == (1, 1)
        assert report["config_error"] == _TRIGGER_ERROR

    def test_the_format_name_ignores_case(self, tmp_path: Path) -> None:
        result = _check(_findings_of_every_kind(tmp_path), "--format", "JSON")

        assert result.stdout == _GOLDEN_REPORT

    def test_a_configuration_that_does_not_load_is_a_document_with_its_error(
        self, tmp_path: Path
    ) -> None:
        result = _check(_invalid_checks_section(tmp_path), "--format", "json")

        assert (result.exit_code, result.stderr) == (1, "")
        assert json.loads(result.stdout) == {
            "format_version": 1,
            "environment": None,
            "checked": [],
            "skipped": [],
            "silenced": [],
            "results": [],
            "errors": 0,
            "warnings": 0,
            "config_error": "the checks section is invalid: "
            "Object contains unknown field `silence`",
        }

    @pytest.mark.parametrize(
        ("arguments", "refusal"),
        [
            (("check", "--format", "json"), "only deploy checks exist"),
            (
                ("check", "--deploy", "--format", "json", "--skip", "loom.rest"),
                "matches no check set",
            ),
            (("check", "--deploy", "--format", "yaml"), "'yaml' is not one of"),
        ],
        ids=["without-deploy", "unknown-skip-path", "unknown-format"],
    )
    def test_a_usage_error_writes_no_json(
        self, tmp_path: Path, arguments: tuple[str, ...], refusal: str
    ) -> None:
        config = _write(tmp_path / "app.yaml", {"app": _SAFE_APP})

        result = runner.invoke(app, [*arguments, str(config)])

        assert (result.exit_code, result.stdout) == (2, "")
        assert refusal in result.stderr

    def test_python_dash_m_runs_the_command(self, tmp_path: Path) -> None:
        config = _findings_of_every_kind(tmp_path)

        result = subprocess.run(
            [sys.executable, "-m", "loom.cli", "check", "--deploy", "--format", "json"]
            + ["--env", "production", str(config)],
            capture_output=True,
            text=True,
            check=False,
            env={**os.environ, "PYTHONPATH": str(SRC)},
        )

        assert result.returncode == 1, result.stderr
        assert result.stdout == _GOLDEN_REPORT
