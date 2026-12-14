"""Diagnostics at the configuration file boundaries."""

from __future__ import annotations

import logging
import traceback
from pathlib import Path
from typing import Any

import pytest
from typer.testing import CliRunner

from loom.cli.app import app
from loom.core.config import ConfigError, load_config
from loom.core.logger.formats import JsonFormatter

_PLACEHOLDER_DETAIL = "a value holds a malformed ${...} placeholder"


class TestConfigParseFailure:
    def test_check_reports_a_malformed_placeholder(
        self, malformed_placeholder_config: Path
    ) -> None:
        result = CliRunner().invoke(app, ["check", "--deploy", str(malformed_placeholder_config)])

        assert result.exit_code == 1
        assert _PLACEHOLDER_DETAIL in result.stderr
        assert "canary" not in result.stderr.casefold()

    def test_check_does_not_report_the_key_of_a_malformed_value(self, tmp_path: Path) -> None:
        config = tmp_path / "nested.yaml"
        config.write_text("jwt:\n  secret:\n    KEYCANARY: ${broken\n", encoding="utf-8")

        result = CliRunner().invoke(app, ["check", "--deploy", str(config)])

        assert "canary" not in result.stderr.casefold()

    def test_load_discards_the_local_parser_exception(
        self, malformed_placeholder_config: Path
    ) -> None:
        with pytest.raises(ConfigError) as caught:
            load_config(str(malformed_placeholder_config))

        assert caught.value.__cause__ is caught.value.__context__ is None
        assert "canary" not in "".join(traceback.format_exception(caught.value)).casefold()

    def test_json_log_does_not_contain_the_parser_exception(
        self, malformed_placeholder_config: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        with pytest.raises(ConfigError) as caught:
            load_config(str(malformed_placeholder_config))
        logging.getLogger(__name__).error("Configuration failed", exc_info=caught.value)

        assert "canary" not in JsonFormatter().format(caplog.records[-1]).casefold()

    def test_load_reports_a_cloud_placeholder_without_its_text(
        self, malformed_placeholder_config: Path, memfs: Any
    ) -> None:
        memfs.pipe("malformed.yaml", malformed_placeholder_config.read_bytes())

        with pytest.raises(ConfigError) as caught:
            load_config("memory://malformed.yaml")

        assert _PLACEHOLDER_DETAIL in str(caught.value)
        assert caught.value.__cause__ is caught.value.__context__ is None
        assert "canary" not in "".join(traceback.format_exception(caught.value)).casefold()

    def test_load_discards_the_cloud_decode_exception(self, memfs: Any) -> None:
        memfs.pipe("invalid.yaml", b"secret: \xffCLOUDCANARY\n")

        with pytest.raises(ConfigError) as caught:
            load_config("memory://invalid.yaml")

        assert "UnicodeDecodeError" in str(caught.value)
        assert caught.value.__cause__ is caught.value.__context__ is None

    @pytest.mark.parametrize(
        ("tag", "detail"),
        [
            pytest.param("int", "ValueError", id="int"),
            pytest.param("float", "ValueError", id="float"),
            pytest.param("bool", "KeyError", id="bool"),
            pytest.param("timestamp", "AttributeError", id="timestamp"),
        ],
    )
    def test_load_reports_only_the_tagged_scalar_error_type(
        self, tmp_path: Path, tag: str, detail: str
    ) -> None:
        config = tmp_path / "tagged.yaml"
        config.write_text(f"a:\n  secret: !!{tag} PROBECANARY\n", encoding="utf-8")

        with pytest.raises(ConfigError) as caught:
            load_config(str(config))

        assert str(caught.value) == f"Failed to parse configuration file {str(config)!r}: {detail}"
        assert "canary" not in str(caught.value).casefold()
        assert caught.value.__cause__ is caught.value.__context__ is None
