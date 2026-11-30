"""The ``loom_isolation`` plugin, as an inner pytest run sees it on a hostile host."""

from __future__ import annotations

import json
import os

import pytest

_HOSTILE_HOST = {
    "AWS_PROFILE": "host-profile",
    "AWS_DEFAULT_PROFILE": "host-profile",
    "AWS_SESSION_TOKEN": "host-token",
    "AWS_CONFIG_FILE": "/host/.aws/config",
    "AWS_ENDPOINT_URL": "https://host.example",
    "AWS_ACCESS_KEY_ID": "host-key",
    "LOOM__APP__NAME": "bogus",
    "APP__X": "bogus",
}
_RECORD_AT_IMPORT = (
    "import json, os, pathlib\npathlib.Path('seen.json').write_text(json.dumps(dict(os.environ)))\n"
)
_ISOLATED = dict.fromkeys(
    (
        "AWS_PROFILE",
        "AWS_DEFAULT_PROFILE",
        "AWS_SESSION_TOKEN",
        "AWS_ENDPOINT_URL",
        "LOOM__APP__NAME",
    )
) | {
    "AWS_CONFIG_FILE": os.devnull,
    "AWS_SHARED_CREDENTIALS_FILE": os.devnull,
    "AWS_ACCESS_KEY_ID": "testing",
    "AWS_SECRET_ACCESS_KEY": "testing",
    "AWS_DEFAULT_REGION": "us-east-1",
}
_PROJECTS = {
    "no project settings": ("", _ISOLATED),
    "ini prefix dropped": (
        '[tool.pytest.ini_options]\nloom_isolation_prefixes = ["APP__"]\n',
        {"APP__X": None},
    ),
    "pytest-env value wins": (
        '[tool.pytest_env]\nAWS_DEFAULT_REGION = "eu-west-1"\n',
        {"AWS_DEFAULT_REGION": "eu-west-1"},
    ),
}


@pytest.fixture
def hostile_host(monkeypatch: pytest.MonkeyPatch) -> None:
    """The host exports an AWS profile, keys and endpoint, and stray overrides."""
    for name, value in _HOSTILE_HOST.items():
        monkeypatch.setenv(name, value)


def _seen_by_a_conftest(pytester: pytest.Pytester, *args: str) -> dict[str, str]:
    pytester.makeconftest(_RECORD_AT_IMPORT)
    pytester.makepyfile("def test_nothing():\n    pass\n")
    pytester.runpytest_subprocess("-p", "no:cacheprovider", *args).assert_outcomes(passed=1)
    return json.loads((pytester.path / "seen.json").read_text(encoding="utf-8"))


@pytest.mark.usefixtures("hostile_host")
class TestPytestIsolation:
    @pytest.mark.parametrize(("project", "expected"), _PROJECTS.values(), ids=list(_PROJECTS))
    def test_a_conftest_reads_the_isolated_environment_at_import(
        self, pytester: pytest.Pytester, project: str, expected: dict[str, str | None]
    ) -> None:
        pytester.makepyprojecttoml(project)

        seen = _seen_by_a_conftest(pytester)

        assert {name: seen.get(name) for name in expected} == expected

    def test_a_run_without_the_plugin_sees_the_host(self, pytester: pytest.Pytester) -> None:
        seen = _seen_by_a_conftest(pytester, "-p", "no:loom_isolation")

        assert seen["AWS_PROFILE"] == "host-profile"

    def test_an_embedded_run_leaves_the_caller_environment_as_it_was(
        self, pytester: pytest.Pytester
    ) -> None:
        pytester.makepyfile("def test_nothing():\n    pass\n")
        before = dict(os.environ)

        pytester.runpytest_inprocess("-p", "no:cacheprovider").assert_outcomes(passed=1)

        assert dict(os.environ) == before
