from __future__ import annotations

import msgspec
import pytest

from loom.core.environment import Environment
from loom.core.logger.levels import QUIET_LIBRARIES, LogLevel
from loom.core.logger.settings import LogFormatName, LogSettings
from loom.testing import make

_LAMBDA = "AWS_LAMBDA_FUNCTION_NAME"


class TestLogSettings:
    def test_the_defaults_are_info_with_no_chosen_format(self) -> None:
        settings = LogSettings()

        assert (settings.format, settings.level, settings.named_levels) == (None, "INFO", {})

    @pytest.mark.parametrize(
        "written",
        [{"level": "info"}, {"named_levels": {"botocore": "info"}}],
        ids=["root", "named"],
    )
    def test_a_level_not_written_as_the_standard_library_names_it_is_refused(
        self, written: dict[str, object]
    ) -> None:
        with pytest.raises(msgspec.ValidationError, match="Invalid enum value 'info'"):
            msgspec.convert(written, LogSettings)

    def test_a_written_logger_level_wins_over_a_quiet_library(self) -> None:
        settings = make(LogSettings, named_levels={"botocore": LogLevel.DEBUG})

        assert settings.logger_levels == {**QUIET_LIBRARIES, "botocore": LogLevel.DEBUG}

    def test_an_unknown_key_is_refused_when_decoded(self) -> None:
        with pytest.raises(msgspec.ValidationError, match="renderer"):
            msgspec.convert({"renderer": "console"}, LogSettings)


@pytest.mark.usefixtures("outside_lambda")
class TestFormatFor:
    @pytest.mark.parametrize(
        ("environment", "expected"),
        [
            (Environment.PRODUCTION, "json"),
            (Environment.STAGING, "json"),
            (Environment.DEVELOPMENT, "json"),
            (Environment.LOCAL, "text"),
            (Environment.TEST, "text"),
        ],
        ids=["production-json", "staging-json", "development-json", "local-text", "test-text"],
    )
    def test_the_environment_picks_json_or_text(
        self, environment: Environment, expected: str
    ) -> None:
        assert make(LogSettings, format=None).format_for(environment) == expected

    def test_inside_lambda_the_format_is_lambda(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv(_LAMBDA, "billing-handler")

        assert make(LogSettings, format=None).format_for(Environment.PRODUCTION) == "lambda"

    def test_a_written_format_wins_over_lambda(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv(_LAMBDA, "billing-handler")

        assert (
            make(LogSettings, format=LogFormatName.JSON).format_for(Environment.PRODUCTION)
            == "json"
        )
