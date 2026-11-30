"""The ``loom_isolation`` plugin, as an inner pytest run sees it on a hostile host."""

from __future__ import annotations

import json
import os

import pytest

_HOSTILE_HOST = {
    "AWS_PROFILE": "host-profile",
    "AWS_DEFAULT_PROFILE": "host-profile",
    "AWS_SESSION_TOKEN": "host-token",
    "LOOM__APP__NAME": "bogus",
    "APP__X": "bogus",
}
_SEEN_FILE = "seen.json"
_RECORD_ENVIRONMENT = f"""
import json
import os
from pathlib import Path


def test_record_environment():
    Path({_SEEN_FILE!r}).write_text(json.dumps(dict(os.environ)))
"""
_DEFAULT_RUN_CLAIMS = {
    "aws files at devnull": {
        "AWS_CONFIG_FILE": os.devnull,
        "AWS_SHARED_CREDENTIALS_FILE": os.devnull,
    },
    "aws profile unset": {
        "AWS_PROFILE": None,
        "AWS_DEFAULT_PROFILE": None,
        "AWS_SESSION_TOKEN": None,
    },
    "loom overrides dropped": {"LOOM__APP__NAME": None},
}


@pytest.fixture
def hostile_host(pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch) -> None:
    """The host exports an AWS profile, a broken AWS config file and stray overrides."""
    broken_config = pytester.path / "host-aws-config"
    broken_config.write_text("[[[ not an ini file\n", encoding="utf-8")
    monkeypatch.setenv("AWS_CONFIG_FILE", str(broken_config))
    for name, value in _HOSTILE_HOST.items():
        monkeypatch.setenv(name, value)


def _environment_seen(pytester: pytest.Pytester, *args: str) -> dict[str, str]:
    pytester.makepyfile(_RECORD_ENVIRONMENT)
    pytester.runpytest_subprocess("-p", "no:cacheprovider", *args).assert_outcomes(passed=1)
    return json.loads((pytester.path / _SEEN_FILE).read_text(encoding="utf-8"))


@pytest.mark.usefixtures("hostile_host")
class TestIsolation:
    @pytest.mark.parametrize(
        "expected", _DEFAULT_RUN_CLAIMS.values(), ids=list(_DEFAULT_RUN_CLAIMS)
    )
    def test_the_inner_run_sees_no_host_setting(
        self, pytester: pytest.Pytester, expected: dict[str, str | None]
    ) -> None:
        seen = _environment_seen(pytester)

        assert {name: seen.get(name) for name in expected} == expected

    def test_a_prefix_from_the_ini_option_is_dropped(self, pytester: pytest.Pytester) -> None:
        pytester.makepyprojecttoml(
            '[tool.pytest.ini_options]\nloom_isolation_prefixes = ["APP__"]\n'
        )

        seen = _environment_seen(pytester)

        assert "APP__X" not in seen

    def test_a_pytest_env_value_wins_over_the_fake_default(self, pytester: pytest.Pytester) -> None:
        pytester.makepyprojecttoml('[tool.pytest_env]\nAWS_DEFAULT_REGION = "eu-west-1"\n')

        seen = _environment_seen(pytester)

        assert seen["AWS_DEFAULT_REGION"] == "eu-west-1"

    def test_disabling_the_plugin_keeps_the_host_environment(
        self, pytester: pytest.Pytester
    ) -> None:
        seen = _environment_seen(pytester, "-p", "no:loom_isolation")

        assert seen["AWS_PROFILE"] == "host-profile"
