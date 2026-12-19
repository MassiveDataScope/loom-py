"""``loom serve``: the HTTP application of a configuration directory, started through uvicorn."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner

from loom.cli.app import app
from loom.core.config.errors import ConfigError
from tests.unit.cli.conftest import RecordingServer

runner = CliRunner(env={"COLUMNS": "400"})

FACTORY_CALL: dict[str, Any] = {"factory": True, "lifespan": "on", "log_config": None}


METRICS_ENABLED = "observability: {prometheus: {enabled: true}}\n"
WORKERS_WARNING = (
    "warning: with --workers 2, each worker keeps its own Prometheus metrics, so a "
    "scrape answers with the numbers of one worker only; run one worker per container "
    "and scale with replicas.\n"
)


class TestServe:
    @pytest.mark.parametrize(
        ("arguments", "options", "variables"),
        [
            pytest.param(
                [],
                {"host": "127.0.0.1", "port": 8000, "workers": 1, "reload": False},
                {"LOOM_CONFIG_DIR": None, "LOOM_ENV": None},
                id="defaults",
            ),
            pytest.param(
                [".", "--env", "stg", "--host", "0.0.0.0", "--port", "9000"]
                + ["--workers", "3", "--reload"],
                {"host": "0.0.0.0", "port": 9000, "workers": 3, "reload": True},
                {"LOOM_CONFIG_DIR": ".", "LOOM_ENV": "staging"},
                id="every-option",
            ),
        ],
    )
    def test_serve_hands_the_factory_to_the_server(
        self,
        server: RecordingServer,
        arguments: list[str],
        options: dict[str, Any],
        variables: dict[str, str | None],
    ) -> None:
        result = runner.invoke(app, ["serve", *arguments])

        assert result.exit_code == 0, result.output
        assert server.calls == [
            (("loom.http.fastapi.app:create_app",), {**FACTORY_CALL, **options})
        ]
        assert server.seen_variables == variables

    def test_a_configuration_error_is_one_line_on_stderr(self, server: RecordingServer) -> None:
        server.raises = ConfigError("the configuration is broken")

        result = runner.invoke(app, ["serve", "."])

        assert result.exit_code == 1
        assert (result.stdout, result.stderr) == ("", "the configuration is broken\n")

    def test_a_configuration_that_does_not_load_stops_the_real_server(self, tmp_path: Path) -> None:
        (tmp_path / "base.yaml").write_text("observability: {}\n", encoding="utf-8")

        result = runner.invoke(app, ["serve", str(tmp_path)])

        assert result.exit_code == 1
        assert result.stdout == ""
        assert result.stderr.startswith("app.name is required")
        assert result.stderr.count("\n") == 1

    def test_serve_names_the_missing_extra(
        self, server: RecordingServer, without_uvicorn: None
    ) -> None:
        result = runner.invoke(app, ["serve"])

        assert result.exit_code == 1
        assert (result.stdout, result.stderr) == (
            "",
            'loom serve needs the rest extra: pip install "loom-kernel[rest]"\n',
        )
        assert server.calls == []

    def test_another_missing_module_is_not_reported_as_the_extra(
        self, uvicorn_missing_a_dependency: str
    ) -> None:
        result = runner.invoke(app, ["serve"])

        assert isinstance(result.exception, ModuleNotFoundError)
        assert result.exception.name == uvicorn_missing_a_dependency

    @pytest.mark.parametrize(
        ("arguments", "refusal"),
        [
            pytest.param(
                ["--env", "bogus"], "unknown environment 'bogus'", id="unknown-environment"
            ),
            pytest.param(["no-such-directory"], "does not exist", id="missing-directory"),
            pytest.param([__file__], "is a file", id="file-instead-of-directory"),
        ],
    )
    def test_the_common_mistakes_are_refused_before_the_server_starts(
        self, server: RecordingServer, arguments: list[str], refusal: str
    ) -> None:
        result = runner.invoke(app, ["serve", *arguments])

        assert result.exit_code == 2
        assert refusal in result.output
        assert server.calls == []

    @pytest.mark.parametrize(
        ("options", "base_yaml", "expected_stderr"),
        [
            pytest.param(
                ["--workers", "2"],
                METRICS_ENABLED,
                WORKERS_WARNING,
                id="several-workers-with-metrics",
            ),
            pytest.param(["--workers", "1"], METRICS_ENABLED, "", id="one-worker"),
            pytest.param(
                ["--workers", "2"],
                "observability: {prometheus: {enabled: false}}\n",
                "",
                id="metrics-disabled",
            ),
            pytest.param(
                ["--workers", "2"],
                "observability: [not, a, section]\n",
                "",
                id="config-does-not-load",
            ),
            pytest.param(
                ["--workers", "2", "--reload"], METRICS_ENABLED, "", id="reload-ignores-workers"
            ),
        ],
    )
    def test_several_workers_with_metrics_warn_once_on_stderr(
        self,
        server: RecordingServer,
        tmp_path: Path,
        options: list[str],
        base_yaml: str,
        expected_stderr: str,
    ) -> None:
        (tmp_path / "base.yaml").write_text(base_yaml, encoding="utf-8")

        result = runner.invoke(app, ["serve", str(tmp_path), *options])

        assert result.exit_code == 0, result.output
        assert (result.stdout, result.stderr) == ("", expected_stderr)
        assert len(server.calls) == 1
