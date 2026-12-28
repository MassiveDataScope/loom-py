"""``loom check --deploy``: the deploy checks for CI, without starting the app.

The command loads a config directory (``base.yaml`` plus the overlay of the
environment) or explicit files, runs every deploy check whatever the
environment, prints each finding with its id and hint, and exits non-zero when
an error remains.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner

from loom.cli.app import app
from tests.helpers.deploy_checks import write_failing_check_module
from tests.helpers.lambda_services import lambda_service
from tests.unit.cli.conftest import (
    _ALERTS_URL,
    _MISSING_WORKER_QUEUE,
    _QUEUE_URL,
    _SAFE_APP,
    _UNAUTHENTICATED_APP,
    Declare,
    FreshLoom,
    Project,
    SetKey,
    WriteConfig,
    _trigger,
)

runner = CliRunner()

_MISSPELT_RULE_SOURCE = """\
from loom.core.use_case import F, Input, Rule, UseCase
from PACKAGE.api import InvoiceArrived, Order


class RegisterInvoice(UseCase[Order, None]):
    rules = (Rule.check(F(InvoiceArrived).numbr, via=str),)

    async def execute(self, invoice: InvoiceArrived = Input()) -> None:
        return None
"""
_MISSPELT_RULE_ERROR = (
    "RegisterInvoice.rules: F(InvoiceArrived).numbr: InvoiceArrived has no field 'numbr'"
)


class TestCheckDeploy:
    @pytest.mark.usefixtures("clear_builtin_resolvers")
    def test_a_use_case_that_does_not_compile_fails(
        self, project: Project, declare: Declare
    ) -> None:
        config = project(declare(None, None, _MISSPELT_RULE_SOURCE))

        result = runner.invoke(app, ["check", "--deploy", str(config)])

        assert (result.exit_code, result.output.splitlines()[-1]) == (
            1,
            "RegisterInvoice.rules: F(InvoiceArrived).numbr: InvoiceArrived has no field 'numbr'",
        )

    def test_a_clean_configuration_passes(self, overlay_project: Path) -> None:
        result = runner.invoke(
            app, ["check", "--deploy", "--env", "production", str(overlay_project)]
        )

        assert result.exit_code == 0, result.output
        assert "loom.rest.E001" not in result.output

    def test_the_environment_picks_the_overlay_of_the_directory(
        self, overlay_project: Path
    ) -> None:
        result = runner.invoke(app, ["check", "--deploy", "--env", "staging", str(overlay_project)])

        assert result.exit_code == 1
        assert "loom.rest.E001" in result.output

    @pytest.mark.usefixtures("clear_builtin_resolvers")
    def test_a_use_case_only_a_yaml_route_brings_is_compiled(
        self, project: Project, declare: Declare, package: str
    ) -> None:
        declare(None, None, _MISSPELT_RULE_SOURCE)
        (project.root / "src" / package / "declared.py").rename(
            project.root / "src" / f"{package}_routed.py"
        )
        route = {
            "use_case": f"{package}_routed:RegisterInvoice",
            "method": "POST",
            "path": "",
        }
        config = project(
            SetKey("app.rest.interfaces.invoices", {"prefix": "/invoices", "routes": [route]})
        )

        result = runner.invoke(app, ["check", "--deploy", str(config)])

        assert (result.exit_code, result.output.splitlines()[-1]) == (1, _MISSPELT_RULE_ERROR)

    def test_without_env_the_selector_variable_picks_the_overlay(
        self, overlay_project: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("LOOM_ENV", "production")

        result = runner.invoke(app, ["check", "--deploy", str(overlay_project)])

        assert result.exit_code == 0, result.output

    def test_an_error_prints_its_id_and_hint_and_fails(
        self, tmp_path: Path, write_config: WriteConfig
    ) -> None:
        config = write_config(tmp_path / "app.yaml", {"app": _UNAUTHENTICATED_APP})

        result = runner.invoke(app, ["check", "--deploy", str(config)])

        assert result.exit_code == 1
        assert "loom.rest.E001" in result.output
        assert "in each section named, configure 'jwt'" in result.output

    def test_two_mechanisms_in_one_section_fail(
        self, tmp_path: Path, write_config: WriteConfig
    ) -> None:
        gateway = {"issuer": "https://idp.example.com", "audience": "shop-api"}
        rest = {**_SAFE_APP["rest"], "auth": {"api_gateway": gateway, "custom": True}}
        config = write_config(tmp_path / "app.yaml", {"app": {**_SAFE_APP, "rest": rest}})

        result = runner.invoke(app, ["check", "--deploy", str(config)])

        assert result.exit_code == 1
        assert "loom.rest.E004" in result.output

    def test_warnings_alone_pass(self, tmp_path: Path, write_config: WriteConfig) -> None:
        document = {"app": {**_SAFE_APP, "rest": {**_SAFE_APP["rest"], "docs_url": "/docs"}}}
        config = write_config(tmp_path / "app.yaml", document)

        result = runner.invoke(app, ["check", "--deploy", str(config)])

        assert result.exit_code == 0, result.output
        assert "loom.rest.W001" in result.output

    def test_explicit_files_are_merged_left_to_right(
        self, tmp_path: Path, write_config: WriteConfig
    ) -> None:
        base = write_config(tmp_path / "one.yaml", {"app": _UNAUTHENTICATED_APP})
        overlay = write_config(tmp_path / "two.yaml", {"app": _SAFE_APP})

        result = runner.invoke(app, ["check", "--deploy", str(base), str(overlay)])

        assert result.exit_code == 0, result.output

    def test_a_directory_and_a_later_file_merge(
        self, tmp_path: Path, write_config: WriteConfig
    ) -> None:
        directory = tmp_path / "config"
        directory.mkdir()
        write_config(directory / "base.yaml", {"app": _SAFE_APP})
        silenced = write_config(tmp_path / "ci.yaml", {"checks": {"silenced": ["loom.rest.W001"]}})

        result = runner.invoke(app, ["check", "--deploy", str(directory), str(silenced)])

        assert result.exit_code == 0, result.output
        assert "checked: app.rest" in result.output
        assert "silenced: loom.rest.W001" in result.output

    def test_silenced_ids_are_listed(self, tmp_path: Path, write_config: WriteConfig) -> None:
        document = {"app": _UNAUTHENTICATED_APP, "checks": {"silenced": ["loom.rest.E001"]}}
        config = write_config(tmp_path / "app.yaml", document)

        result = runner.invoke(app, ["check", "--deploy", str(config)])

        assert result.exit_code == 0, result.output
        assert "silenced: loom.rest.E001" in result.output

    def test_an_unknown_environment_is_refused_at_parse_time(self, overlay_project: Path) -> None:
        result = runner.invoke(app, ["check", "--deploy", "--env", "live", str(overlay_project)])

        assert result.exit_code == 2
        assert "unknown environment 'live'" in result.output

    def test_without_deploy_the_command_says_what_it_needs(self, overlay_project: Path) -> None:
        result = runner.invoke(app, ["check", str(overlay_project)])

        assert result.exit_code == 2
        assert "--deploy" in result.output

    def test_a_fresh_process_loads_the_checks_of_every_installed_area(
        self, tmp_path: Path, write_config: WriteConfig, fresh_loom: FreshLoom
    ) -> None:
        config = write_config(
            tmp_path / "app.yaml",
            {
                "app": _UNAUTHENTICATED_APP,
                "stores": {
                    "default": {"backend": "sqlalchemy", "url": "${oc.env:DATABASE_URL}"},
                    "settings": {"cursors": {"signing": "unsigned"}},
                },
            },
        )

        result = fresh_loom("check", "--deploy", str(config))

        assert result.returncode == 1, result.stderr
        assert "loom.rest.E001" in result.stdout
        assert "loom.cursors.E001" in result.stdout

    def test_the_app_rest_checks_run_without_fastapi_installed(
        self, tmp_path: Path, write_config: WriteConfig, fresh_loom: FreshLoom
    ) -> None:
        config = write_config(tmp_path / "app.yaml", {"app": _UNAUTHENTICATED_APP})

        result = fresh_loom("check", "--deploy", str(config), blocked=("fastapi", "starlette"))

        assert result.returncode == 1, result.stderr
        assert "loom.rest.E001" in result.stdout
        assert "app.rest (" not in result.stdout.partition("skipped:")[2]

    def test_skipping_app_rest_runs_the_rest_of_the_checks_without_fastapi(
        self, tmp_path: Path, write_config: WriteConfig, fresh_loom: FreshLoom
    ) -> None:
        observability = {"log": {"format": "xml"}}
        config = write_config(
            tmp_path / "app.yaml", {"app": _UNAUTHENTICATED_APP, "observability": observability}
        )

        result = fresh_loom(
            "check", "--deploy", "--skip", "app.rest", str(config), blocked=("fastapi",)
        )

        assert result.returncode == 1, result.stderr
        assert "loom.logger.E001" in result.stdout
        assert (
            "skipped: app.entry_points (not declared), app.rest (left out by the process)"
            in result.stdout
        )

    def test_an_undeclared_app_rest_is_skipped_and_never_imported(
        self, tmp_path: Path, write_config: WriteConfig, fresh_loom: FreshLoom
    ) -> None:
        config = write_config(tmp_path / "worker.yaml", {"app": {"name": "acme"}})

        result = fresh_loom("check", "--deploy", str(config), blocked=("fastapi",))

        assert result.returncode == 0, result.stderr
        assert "skipped: app.entry_points (not declared), app.rest (not declared)" in result.stdout

    def test_a_skip_path_that_matches_nothing_is_a_usage_error(
        self, tmp_path: Path, write_config: WriteConfig
    ) -> None:
        config = write_config(tmp_path / "app.yaml", {"app": _SAFE_APP})

        result = runner.invoke(app, ["check", "--deploy", "--skip", "loom.rest", str(config)])

        assert result.exit_code == 2
        assert "loom.rest matches no check set" in result.output

    def test_an_invalid_checks_section_is_refused_before_an_unknown_skip_path(
        self, tmp_path: Path, write_config: WriteConfig
    ) -> None:
        config = write_config(tmp_path / "app.yaml", {"app": _SAFE_APP, "checks": {"silence": []}})

        result = runner.invoke(app, ["check", "--deploy", "--skip", "loom.rest", str(config)])

        assert (result.exit_code, result.stdout) == (1, "")
        assert "the checks section is invalid" in result.stderr

    def test_the_report_lists_the_paths_it_checked(
        self, tmp_path: Path, write_config: WriteConfig
    ) -> None:
        observability = {"log": {"format": "xml"}}
        config = write_config(
            tmp_path / "app.yaml", {"app": _SAFE_APP, "observability": observability}
        )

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
        self, tmp_path: Path, write_config: WriteConfig, options: tuple[str, ...]
    ) -> None:
        trigger = {"source": "eventbridge", "job": "Missing", "identity": {"subject": "svc:x"}}
        document = {"app": _SAFE_APP, "services": {"events": lambda_service(trigger)}}
        config = write_config(tmp_path / "app.yaml", document)

        result = runner.invoke(app, ["check", "--deploy", *options, str(config)])

        assert result.exit_code == 1
        assert "'Missing', which is no discovered Job" in result.output

    @pytest.mark.parametrize(
        ("declarations", "message"),
        [
            (
                {
                    "services": {"worker": _trigger("jobs", queue={"name": "unknown"})},
                    "sqs": {
                        "queues": {"alerts": {"url": _ALERTS_URL}, "jobs": {"url": _QUEUE_URL}}
                    },
                },
                _MISSING_WORKER_QUEUE,
            ),
            (
                {"sqs": {"queues": {"jobs": {"url": _QUEUE_URL, "visibility_timeout_s": -1}}}},
                "Config section 'sqs.queues' failed validation as 'dict': "
                "Expected `int` >= 0 - at `$[...].visibility_timeout_s`",
            ),
        ],
        ids=["service-names-no-queue", "producer-with-invalid-queue-attribute"],
    )
    def test_queue_declarations_are_checked(
        self, tmp_path: Path, write_config: WriteConfig, declarations: dict[str, Any], message: str
    ) -> None:
        config = write_config(tmp_path / "app.yaml", {"app": _SAFE_APP, **declarations})

        result = runner.invoke(app, ["check", "--deploy", str(config)])

        assert result.exit_code == 1
        assert message in result.stderr

    def test_a_visibility_under_the_timeout_of_the_consuming_service_fails(
        self, tmp_path: Path, write_config: WriteConfig
    ) -> None:
        worker = lambda_service({"source": "jobs", "queue": {"name": "jobs"}}, timeout_s=60)
        queue = {"url": "https://sqs.eu-west-1.amazonaws.com/1/jobs", "visibility_timeout_s": 30}
        document = {
            "app": _SAFE_APP,
            "services": {"worker": worker},
            "sqs": {"queues": {"jobs": queue}},
        }
        config = write_config(tmp_path / "app.yaml", document)

        result = runner.invoke(app, ["check", "--deploy", str(config)])

        assert result.exit_code == 1
        assert (
            "sqs.queues.jobs.visibility_timeout_s (30) is under "
            "services.worker.runtime.timeout_s (60)"
        ) in result.output

    def test_a_missing_server_package_does_not_hide_the_rest_checks(
        self, tmp_path: Path, write_config: WriteConfig, fresh_loom: FreshLoom
    ) -> None:
        config = write_config(tmp_path / "app.yaml", {"app": _UNAUTHENTICATED_APP})

        result = fresh_loom("check", "--deploy", str(config), blocked=("uvicorn", "httptools"))

        assert result.returncode == 1, result.stderr
        assert "loom.rest.E001" in result.stdout

    def test_the_application_check_modules_run_from_its_code_path(
        self, tmp_path: Path, write_config: WriteConfig, fresh_loom: FreshLoom
    ) -> None:
        check = write_failing_check_module(tmp_path / "src")
        area, key = check.trigger.split(".")
        document = {"app": _SAFE_APP, area: {key: True}, "checks": check.checks_section()}
        config = write_config(tmp_path / "app.yaml", document)

        result = fresh_loom("check", "--deploy", str(config))

        assert result.returncode == 1, result.stderr
        assert check.check_id in result.stdout

    def test_an_override_variable_is_checked_like_the_files(
        self, tmp_path: Path, write_config: WriteConfig, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        config = write_config(tmp_path / "app.yaml", {"app": _SAFE_APP})
        monkeypatch.setenv("LOOM__OBSERVABILITY__LOG__LEVEL", "LOUD")

        result = runner.invoke(app, ["check", "--deploy", str(config)])

        assert result.exit_code == 1, result.output
        assert "loom.logger.E002" in result.output

    def test_skip_leaves_out_an_area_for_a_process_serving_no_http(
        self, tmp_path: Path, write_config: WriteConfig
    ) -> None:
        config = write_config(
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
        write_config: WriteConfig,
    ) -> None:
        log_settings = {"format": "xml", "level": "${secrets:log_level}"}
        document = {
            "app": _SAFE_APP,
            "secrets": {"log_level": {"ssm": "/logging/level"}},
            "observability": {"log": log_settings},
        }
        config = write_config(tmp_path / "app.yaml", document)

        result = runner.invoke(app, ["check", "--deploy", str(config)])

        assert result.exit_code == 1, result.output
        assert "loom.logger.E001" in result.output

    @pytest.mark.parametrize(
        "code_path", ["${oc.env:CODE_DIR}", 5, ["src"]], ids=["placeholder", "integer", "list"]
    )
    def test_a_code_path_that_is_not_a_literal_path_fails(
        self, tmp_path: Path, write_config: WriteConfig, code_path: object
    ) -> None:
        config = write_config(tmp_path / "app.yaml", {"app": {**_SAFE_APP, "code_path": code_path}})

        result = runner.invoke(app, ["check", "--deploy", str(config)])

        assert result.exit_code == 1
        assert "app.code_path" in result.output


class TestCheckDeployJson:
    @pytest.mark.parametrize("name", ["json", "JSON"])
    def test_the_report_is_one_json_document_on_stdout(
        self,
        tmp_path: Path,
        write_config: WriteConfig,
        findings_of_every_kind: dict[str, Any],
        name: str,
    ) -> None:
        config = write_config(tmp_path / "app.yaml", findings_of_every_kind)

        result = runner.invoke(
            app, ["check", "--deploy", "--env", "production", "--format", name, str(config)]
        )

        assert (result.exit_code, result.stderr) == (1, "")
        document = json.loads(result.stdout)
        results = document.pop("results")
        assert [(found["id"], found["level"]) for found in results] == [
            ("loom.rest.E001", "error"),
            ("loom.rest.W001", "warning"),
        ]
        assert all(found["message"] and found["hint"] for found in results)
        assert document == {
            "format_version": 1,
            "environment": "production",
            "checked": ["app.rest", "observability.log"],
            "skipped": [
                {"path": "app.entry_points", "reason": "not declared"},
                {"path": "stores", "reason": "not declared"},
                {"path": "stores.settings.cursors", "reason": "not declared"},
            ],
            "silenced": ["loom.cursors.E001"],
            "jobs_without_service": [],
            "errors": 1,
            "warnings": 1,
            "config_error": None,
        }

    def test_a_refused_trigger_keeps_the_findings_next_to_the_error(
        self,
        tmp_path: Path,
        write_config: WriteConfig,
        findings_of_every_kind: dict[str, Any],
    ) -> None:
        services = {"events": _trigger("eventbridge", job="Missing")}
        config = write_config(
            tmp_path / "app.yaml", {**findings_of_every_kind, "services": services}
        )

        result = runner.invoke(app, ["check", "--deploy", "--format", "json", str(config)])

        document = json.loads(result.stdout)
        assert (result.exit_code, document["errors"], document["warnings"]) == (1, 1, 1)
        assert "names 'Missing', which is no discovered Job" in document["config_error"]

    def test_what_an_application_module_prints_stays_out_of_the_document(
        self, tmp_path: Path, write_config: WriteConfig, fresh_loom: FreshLoom
    ) -> None:
        (tmp_path / "src").mkdir()
        (tmp_path / "src" / "noisy_checks.py").write_text("print('loading')\n", encoding="utf-8")
        document = {"app": _SAFE_APP, "checks": {"modules": ["noisy_checks"]}}
        config = write_config(tmp_path / "app.yaml", document)

        result = fresh_loom("check", "--deploy", "--format", "json", str(config))

        assert result.returncode == 0, result.stderr
        assert json.loads(result.stdout)["config_error"] is None
        assert "loading" in result.stderr

    def test_a_configuration_that_does_not_load_is_a_document_with_its_error(
        self, tmp_path: Path, write_config: WriteConfig
    ) -> None:
        config = write_config(tmp_path / "app.yaml", {"app": _SAFE_APP, "checks": {"silence": []}})

        result = runner.invoke(app, ["check", "--deploy", "--format", "json", str(config)])

        assert (result.exit_code, result.stderr) == (1, "")
        assert json.loads(result.stdout) == {
            "format_version": 1,
            "environment": None,
            "checked": [],
            "skipped": [],
            "silenced": [],
            "results": [],
            "jobs_without_service": [],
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
        self,
        tmp_path: Path,
        write_config: WriteConfig,
        arguments: tuple[str, ...],
        refusal: str,
    ) -> None:
        config = write_config(tmp_path / "app.yaml", {"app": _SAFE_APP})

        result = runner.invoke(app, [*arguments, str(config)])

        assert (result.exit_code, result.stdout) == (2, "")
        assert refusal in result.stderr
