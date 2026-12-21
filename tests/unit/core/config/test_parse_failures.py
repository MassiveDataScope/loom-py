"""Diagnostics at the configuration file boundaries."""

from __future__ import annotations

import logging
import os
import traceback
from pathlib import Path

import pytest
from typer.testing import CliRunner

from loom.cli.app import app
from loom.core.config import ConfigError
from loom.core.config.loader import load_config
from loom.core.logger.formats import JsonFormatter
from tests.helpers.config_parse_cases import TAGGED_SCALARS

_PLACEHOLDER_DETAIL = "a value holds a malformed ${...} placeholder"


_NOT_A_LIST = "includes must be a list of paths"
_NOT_A_PATH = (
    "includes.0 is an include entry that copies a key or calls a resolver, but includes load "
    "before any service's secrets open: write the file's path, with ${oc.env:VAR} at most"
)


class TestConfigParseFailure:
    def test_check_reports_a_malformed_placeholder(
        self, malformed_placeholder_config: Path
    ) -> None:
        result = CliRunner().invoke(app, ["check", "--deploy", str(malformed_placeholder_config)])

        assert result.exit_code == 1
        assert _PLACEHOLDER_DETAIL in result.stderr
        assert "canary" not in result.stderr.casefold()

    @pytest.mark.parametrize(
        "config_document",
        [pytest.param(b"jwt:\n  secret:\n    KEYCANARY: ${broken\n", id="nested-key")],
        indirect=True,
    )
    def test_check_does_not_report_the_key_of_a_malformed_value(
        self, config_document: Path
    ) -> None:
        result = CliRunner().invoke(app, ["check", "--deploy", str(config_document)])

        assert result.exit_code == 1
        assert _PLACEHOLDER_DETAIL in result.stderr
        assert "canary" not in (result.stdout + result.stderr).casefold()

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
        self, cloud_malformed_placeholder_config: str
    ) -> None:
        with pytest.raises(ConfigError) as caught:
            load_config(cloud_malformed_placeholder_config)

        assert _PLACEHOLDER_DETAIL in str(caught.value)
        assert caught.value.__cause__ is caught.value.__context__ is None
        assert "canary" not in "".join(traceback.format_exception(caught.value)).casefold()

    def test_cloud_parse_failure_omits_file_text_from_traceback_locals(
        self, cloud_malformed_placeholder_config: str
    ) -> None:
        with pytest.raises(ConfigError) as caught:
            load_config(cloud_malformed_placeholder_config)

        self._assert_safe_traceback_locals(caught.value)

    def test_an_included_cloud_failure_omits_file_text_from_traceback_locals(
        self, cloud_including_config: Path
    ) -> None:
        with pytest.raises(ConfigError) as caught:
            load_config(str(cloud_including_config))

        self._assert_safe_traceback_locals(caught.value)

    def test_load_discards_the_cloud_decode_exception(self, cloud_invalid_utf8_config: str) -> None:
        with pytest.raises(ConfigError) as caught:
            load_config(cloud_invalid_utf8_config)

        assert "UnicodeDecodeError" in str(caught.value)
        assert caught.value.__cause__ is caught.value.__context__ is None

    @pytest.mark.parametrize(
        ("config_document", "detail"), TAGGED_SCALARS, indirect=["config_document"]
    )
    def test_load_reports_only_safe_tagged_scalar_details(
        self, config_document: Path, detail: str
    ) -> None:
        with pytest.raises(ConfigError) as caught:
            load_config(str(config_document))

        assert str(caught.value) == (
            f"Failed to parse configuration file {str(config_document)!r}: {detail}"
        )
        assert "canary" not in str(caught.value).casefold()
        assert caught.value.__cause__ is caught.value.__context__ is None

    @pytest.mark.parametrize(
        ("config_document", "detail"),
        [
            pytest.param(b"includes: ['${nokey.PROBECANARY}']\n", _NOT_A_PATH, id="key"),
            pytest.param(b"- PROBECANARY\n", "ConfigTypeError", id="root-list"),
            pytest.param(b"includes: PROBECANARY\n", "ValueError", id="include-scalar"),
            pytest.param(b"includes: {PROBECANARY: 1}\n", _NOT_A_LIST, id="include-mapping"),
            pytest.param(b"includes: {}\n", _NOT_A_LIST, id="include-empty-mapping"),
            pytest.param(b"includes: {0: PROBECANARY}\n", _NOT_A_LIST, id="include-index-mapping"),
        ],
        indirect=["config_document"],
    )
    def test_load_reports_only_safe_document_details(
        self, config_document: Path, detail: str
    ) -> None:
        with pytest.raises(ConfigError) as caught:
            load_config(str(config_document))

        assert str(caught.value) == (
            f"Failed to load configuration file {str(config_document)!r}: {detail}"
        )
        assert caught.value.__cause__ is caught.value.__context__ is None
        self._assert_safe_traceback_locals(caught.value)

    @pytest.mark.skipif(
        os.name != "posix" or os.geteuid() == 0,
        reason="requires POSIX permissions enforced for the current user",
    )
    def test_load_reports_only_the_local_read_error_type(self, unreadable_config: Path) -> None:
        with pytest.raises(ConfigError) as caught:
            load_config(str(unreadable_config))

        assert str(caught.value) == (
            f"Failed to parse configuration file {str(unreadable_config)!r}: PermissionError"
        )
        assert caught.value.__cause__ is caught.value.__context__ is None

    def _assert_safe_traceback_locals(self, error: ConfigError) -> None:
        captured: traceback.TracebackException | None = traceback.TracebackException.from_exception(
            error, capture_locals=True
        )
        loom_locals = []
        while captured is not None:
            loom_locals += [
                frame.locals
                for frame in captured.stack
                if "/src/loom/" in Path(frame.filename).as_posix()
            ]
            captured = captured.__cause__ or captured.__context__
        assert loom_locals
        assert "canary" not in repr(loom_locals).casefold()
