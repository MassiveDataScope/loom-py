"""``loom serve``: the HTTP application of a configuration directory, started through uvicorn."""

from __future__ import annotations

from typing import Any

import pytest
from typer.testing import CliRunner

from loom.cli.app import app
from loom.core.config.errors import ConfigError
from tests.unit.cli.conftest import RecordingServer

runner = CliRunner()

FACTORY_CALL: dict[str, Any] = {"factory": True, "log_config": None}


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
                ["conf", "--env", "staging", "--host", "0.0.0.0", "--port", "9000"]
                + ["--workers", "3", "--reload"],
                {"host": "0.0.0.0", "port": 9000, "workers": 3, "reload": True},
                {"LOOM_CONFIG_DIR": "conf", "LOOM_ENV": "staging"},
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

    def test_a_configuration_error_is_one_line(self, server: RecordingServer) -> None:
        server.raises = ConfigError("unknown environment 'bogus'")

        result = runner.invoke(app, ["serve", "conf"])

        assert result.exit_code == 1
        assert result.output == "unknown environment 'bogus'\n"

    def test_serve_names_the_missing_extra(
        self, server: RecordingServer, without_uvicorn: None
    ) -> None:
        result = runner.invoke(app, ["serve"])

        assert result.exit_code == 1
        assert result.output == 'loom serve needs the rest extra: pip install "loom-kernel[rest]"\n'
        assert server.calls == []
